package connectx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/types/known/wrapperspb"

	httpserver "github.com/a1exv1/go-platform-httpserver"

	connectx "github.com/a1exv1/go-platform-connect"
)

// Процедуры тестового сервиса. Сообщения — wrapperspb.StringValue: модуль
// библиотеки обходится без кодогенерации.
const (
	testService      = "test.v1.TestService"
	procUnary        = "/" + testService + "/Unary"
	procGet          = "/" + testService + "/Get"
	procServerStream = "/" + testService + "/ServerStream"
	procBidi         = "/" + testService + "/Bidi"
)

var (
	specUnary        = connect.Spec{Procedure: procUnary, StreamType: connect.StreamTypeUnary}
	specGet          = connect.Spec{Procedure: procGet, StreamType: connect.StreamTypeUnary, IdempotencyLevel: connect.IdempotencyNoSideEffects}
	specServerStream = connect.Spec{Procedure: procServerStream, StreamType: connect.StreamTypeServer}
	specBidi         = connect.Spec{Procedure: procBidi, StreamType: connect.StreamTypeBidi}
)

type unaryFunc func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error)

// streamFunc обслуживает серверный стрим: send отправляет очередной ответ.
type streamFunc func(ctx context.Context, req *wrapperspb.StringValue, send func(*wrapperspb.StringValue) error) error

func unaryMethod(spec connect.Spec, fn unaryFunc) connect.Method {
	return connect.Method{Spec: spec, Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		req := new(wrapperspb.StringValue)
		if err := stream.Receive(req); err != nil {
			return err
		}
		res, err := fn(ctx, req)
		if err != nil {
			return err
		}
		return stream.Send(res)
	}}
}

func serverStreamMethod(spec connect.Spec, fn streamFunc) connect.Method {
	return connect.Method{Spec: spec, Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		req := new(wrapperspb.StringValue)
		if err := stream.Receive(req); err != nil {
			return err
		}
		return fn(ctx, req, func(m *wrapperspb.StringValue) error { return stream.Send(m) })
	}}
}

// echoBidi отвечает на каждое сообщение тем же значением.
func echoBidi() connect.Method {
	return connect.Method{Spec: specBidi, Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
		for {
			m := new(wrapperspb.StringValue)
			if err := stream.Receive(m); err != nil {
				return nil //nolint:nilerr // io.EOF — конец потока клиента
			}
			if err := stream.Send(m); err != nil {
				return err
			}
		}
	}}
}

func echo(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	return wrapperspb.String(req.GetValue()), nil
}

// notifier будит ожидающих при каждом изменении состояния.
type notifier struct {
	mu sync.Mutex
	ch chan struct{}
}

// changed возвращает канал, который закроется при следующем notify.
func (n *notifier) changed() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ch == nil {
		n.ch = make(chan struct{})
	}
	return n.ch
}

func (n *notifier) notify() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ch != nil {
		close(n.ch)
		n.ch = nil
	}
}

// waitFor ждёт, пока cond не станет истинным; cond проверяется после каждого
// изменения. Таймаут — страховка от зависания теста, а не ожидание события.
func waitFor(t *testing.T, n *notifier, what string, cond func() bool) {
	t.Helper()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for {
		ch := n.changed()
		if cond() {
			return
		}
		select {
		case <-ch:
		case <-timeout.C:
			t.Fatalf("не дождались: %s", what)
		}
	}
}

// logBuffer собирает JSON-записи логгера; безопасен для горутин.
type logBuffer struct {
	notifier
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	n, err := b.buf.Write(p)
	b.mu.Unlock()
	b.notify()
	return n, err
}

// records возвращает записи с сообщением msg.
func (b *logBuffer) records(t *testing.T, msg string) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("запись лога не JSON: %q: %v", line, err)
		}
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const accessLogMessage = "http request"

// env — сервер ядра с адаптером и наблюдаемость для проверок.
type env struct {
	srv     *httpserver.Server
	base    string
	logs    *logBuffer
	spans   *spanSink
	metrics *sdkmetric.ManualReader
}

type envConfig struct {
	cfg        httpserver.Config
	serverOpts []connectx.Option
	mountOpts  []connecthttp.Option
	httpOpts   []httpserver.Option
	methods    []connect.Method
	// setup вызывается после регистрации методов и до Mount.
	setup func(cs *connect.Server)
	// noStart — не запускать сервер (проверки до Start).
	noStart bool
}

// startEnv поднимает сервер ядра на 127.0.0.1:0 с адаптером. Stop — в
// t.Cleanup, если тест не остановил сервер сам.
func startEnv(t *testing.T, ec envConfig) *env {
	t.Helper()
	e := &env{logs: &logBuffer{}, spans: &spanSink{}, metrics: sdkmetric.NewManualReader()}
	logger := slog.New(slog.NewJSONHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(e.spans))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(e.metrics))
	cfg := ec.cfg
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:0"
	}
	opts := append([]httpserver.Option{
		httpserver.WithLogger(logger),
		httpserver.WithTracerProvider(tp),
		httpserver.WithMeterProvider(mp),
		httpserver.WithPropagator(propagation.TraceContext{}),
	}, ec.httpOpts...)
	srv, err := httpserver.New(cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	cs := connectx.NewServer(append([]connectx.Option{connectx.WithLogger(logger)}, ec.serverOpts...)...)
	cs.Register(ec.methods...)
	if ec.setup != nil {
		ec.setup(cs)
	}
	connectx.Mount(srv, cs, ec.mountOpts...)
	e.srv = srv
	if ec.noStart {
		return e
	}
	if err := srv.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx) // повторный Stop после остановки в тесте — no-op
	})
	e.base = "http://" + srv.Addr().String()
	return e
}

type protocol string

const (
	protoConnect protocol = "connect"
	protoGRPC    protocol = "grpc"
	protoGRPCWeb protocol = "grpcweb"
)

var allProtocols = []protocol{protoConnect, protoGRPC, protoGRPCWeb}

// h1Client — HTTP/1.1 без пула между тестами.
func h1Client() *http.Client {
	return &http.Client{Transport: &http.Transport{}}
}

// h2cClient — HTTP/2 без TLS (gRPC).
func h2cClient() *http.Client {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{Protocols: &p}}
}

// client возвращает клиента протокола p; gRPC идёт по h2c, остальные — по
// HTTP/1.1.
func (e *env) client(p protocol, opts ...connecthttp.Option) *connect.Client {
	switch p {
	case protoGRPC:
		return connect.NewClient(connecthttp.NewTransport(h2cClient(), e.base, append(opts, connecthttp.WithGRPC())...))
	case protoGRPCWeb:
		return connect.NewClient(connecthttp.NewTransport(h1Client(), e.base, append(opts, connecthttp.WithGRPCWeb())...))
	default:
		return connect.NewClient(connecthttp.NewTransport(h1Client(), e.base, opts...))
	}
}

// callUnary вызывает унарную процедуру и возвращает ответ или ошибку.
func callUnary(ctx context.Context, c *connect.Client, spec connect.Spec, v string) (*wrapperspb.StringValue, error) {
	res := new(wrapperspb.StringValue)
	if err := c.CallUnary(ctx, spec, wrapperspb.String(v), res); err != nil {
		return nil, err
	}
	return res, nil
}

// accessLog возвращает единственную запись access-log. Запись пишется после
// ответа, поэтому её ждут.
func (e *env) accessLog(t *testing.T) map[string]any {
	t.Helper()
	waitFor(t, &e.logs.notifier, "запись access-log", func() bool {
		return len(e.logs.records(t, accessLogMessage)) >= 1
	})
	recs := e.logs.records(t, accessLogMessage)
	if len(recs) != 1 {
		t.Fatalf("записей access-log %d, ожидалась одна:\n%s", len(recs), e.logs)
	}
	return recs[0]
}

// spanSink — процессор спанов с ожиданием завершения.
type spanSink struct {
	notifier
	mu    sync.Mutex
	ended []sdktrace.ReadOnlySpan
}

func (s *spanSink) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (s *spanSink) OnEnd(sp sdktrace.ReadOnlySpan) {
	s.mu.Lock()
	s.ended = append(s.ended, sp)
	s.mu.Unlock()
	s.notify()
}
func (s *spanSink) Shutdown(context.Context) error   { return nil }
func (s *spanSink) ForceFlush(context.Context) error { return nil }

func (s *spanSink) snapshot() []sdktrace.ReadOnlySpan {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]sdktrace.ReadOnlySpan(nil), s.ended...)
}

// serverSpan возвращает единственный завершённый спан сервера.
func (e *env) serverSpan(t *testing.T) sdktrace.ReadOnlySpan {
	t.Helper()
	waitFor(t, &e.spans.notifier, "спан сервера", func() bool { return len(e.spans.snapshot()) >= 1 })
	spans := e.spans.snapshot()
	if len(spans) != 1 {
		t.Fatalf("спанов %d, ожидался один", len(spans))
	}
	return spans[0]
}
