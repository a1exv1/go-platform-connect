package connectx_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/types/known/wrapperspb"

	httpserver "github.com/a1exv1/go-platform-httpserver"

	connectx "github.com/a1exv1/go-platform-connect"
)

// receiveAll читает серверный стрим до конца и возвращает значения и
// итоговую ошибку (nil — чистый конец).
func receiveAll(stream connect.ClientStream) ([]string, error) {
	var got []string
	for {
		m := new(wrapperspb.StringValue)
		err := stream.Receive(m)
		if errors.Is(err, io.EOF) {
			return got, nil
		}
		if err != nil {
			return got, err
		}
		got = append(got, m.GetValue())
	}
}

// TestStreamOutlivesWriteTimeout: стрим через Mount не обрывается по
// WriteTimeout сервера, унарный вызов — обрывается (защита сохраняется).
func TestStreamOutlivesWriteTimeout(t *testing.T) {
	t.Parallel()
	for _, p := range []protocol{protoConnect, protoGRPC} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			e := startEnv(t, envConfig{
				cfg: httpserver.Config{WriteTimeout: 200 * time.Millisecond},
				methods: []connect.Method{
					serverStreamMethod(specServerStream, func(_ context.Context, _ *wrapperspb.StringValue, send func(*wrapperspb.StringValue) error) error {
						if err := send(wrapperspb.String("first")); err != nil {
							return err
						}
						<-release
						return send(wrapperspb.String("second"))
					}),
					unaryMethod(specUnary, func(_ context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						<-release
						return req, nil
					}),
				},
			})
			// Единственное реальное ожидание: WriteTimeout сервера нельзя
			// подменить часами. 400 ms вдвое больше WriteTimeout 200 ms.
			timer := time.AfterFunc(400*time.Millisecond, func() { close(release) })
			t.Cleanup(func() { timer.Stop() })

			c := e.client(p)
			unaryErr := make(chan error, 1)
			go func() {
				_, err := callUnary(t.Context(), c, specUnary, "x")
				unaryErr <- err
			}()
			stream, err := c.CallServerStream(t.Context(), specServerStream, wrapperspb.String("x"))
			if err != nil {
				t.Fatal(err)
			}
			got, err := receiveAll(stream)
			if err != nil || !slices.Equal(got, []string{"first", "second"}) {
				t.Fatalf("стрим: %v, %v; want [first second] без ошибки", got, err)
			}
			if err := <-unaryErr; err == nil {
				t.Error("унарный вызов пережил WriteTimeout: Mount не должен снимать дедлайны с унарных")
			}
		})
	}
}

// TestStreamCanceledOnStop: стрим отменяется по Stopping (клиент получает
// Canceled), унарный вызов в том же Stop дорабатывает.
func TestStreamCanceledOnStop(t *testing.T) {
	t.Parallel()
	for _, p := range []protocol{protoConnect, protoGRPC, protoGRPCWeb} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			unaryEntered := make(chan struct{})
			unaryRelease := make(chan struct{})
			var unaryCtx context.Context
			e := startEnv(t, envConfig{methods: []connect.Method{
				serverStreamMethod(specServerStream, func(ctx context.Context, _ *wrapperspb.StringValue, send func(*wrapperspb.StringValue) error) error {
					if err := send(wrapperspb.String("first")); err != nil {
						return err
					}
					<-ctx.Done()
					return ctx.Err()
				}),
				unaryMethod(specUnary, func(ctx context.Context, req *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
					unaryCtx = ctx
					close(unaryEntered)
					<-unaryRelease
					return req, nil
				}),
			}})
			c := e.client(p)
			stream, err := c.CallServerStream(t.Context(), specServerStream, wrapperspb.String("x"))
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.Receive(new(wrapperspb.StringValue)); err != nil {
				t.Fatalf("первое сообщение: %v", err)
			}
			unaryRes := make(chan error, 1)
			go func() {
				res, err := callUnary(t.Context(), e.client(p), specUnary, "unary")
				if err == nil && res.GetValue() != "unary" {
					err = errors.New("unexpected response " + res.GetValue())
				}
				unaryRes <- err
			}()
			<-unaryEntered

			stopErr := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				stopErr <- e.srv.Stop(ctx)
			}()
			// Стрим завершается, пока унарный вызов ещё работает.
			_, err = receiveAll(stream)
			if connect.CodeOf(err) != connect.CodeCanceled {
				t.Fatalf("стрим: %v, want Canceled", err)
			}
			// Стрим отменён по Stopping, а не общей отменой ctx запросов перед
			// дедлайном Stop: ctx унарного вызова ещё жив.
			if err := unaryCtx.Err(); err != nil {
				t.Fatalf("ctx унарного вызова отменён (%v): стрим закрыт не по Stopping", err)
			}
			close(unaryRelease)
			if err := <-unaryRes; err != nil {
				t.Fatalf("унарный вызов не доработал: %v", err)
			}
			if err := <-stopErr; err != nil {
				t.Fatalf("Stop: %v", err)
			}
		})
	}
}

func TestBidi(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{methods: []connect.Method{echoBidi()}})
	t.Run("h2c", func(t *testing.T) {
		t.Parallel()
		stream, err := e.client(protoGRPC).CallClientStream(t.Context(), specBidi)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(wrapperspb.String("ping")); err != nil {
			t.Fatal(err)
		}
		m := new(wrapperspb.StringValue)
		if err := stream.Receive(m); err != nil || m.GetValue() != "ping" {
			t.Fatalf("ответ %q, %v", m.GetValue(), err)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
		if got, err := receiveAll(stream); err != nil || len(got) != 0 {
			t.Fatalf("конец стрима: %v, %v", got, err)
		}
	})
	t.Run("HTTP/1.1 — 505", func(t *testing.T) {
		t.Parallel()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.base+procBidi, strings.NewReader(""))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/connect+proto")
		resp, err := h1Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusHTTPVersionNotSupported {
			t.Fatalf("статус %d, want 505", resp.StatusCode)
		}
	})
}

func TestConnectGet(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specGet, echo)}})
	res, err := callUnary(t.Context(), e.client(protoConnect, connecthttp.WithHTTPGet()), specGet, "cached")
	if err != nil || res.GetValue() != "cached" {
		t.Fatalf("GET: %v, %v", res, err)
	}
	if rec := e.accessLog(t); rec["method"] != http.MethodGet || rec["level"] != "INFO" {
		t.Errorf("access-log: %v", rec)
	}
}

func TestReadMaxBytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		opts []connecthttp.Option
		size int
	}{
		{"умолчание 4 МиБ", nil, 4<<20 + 1},
		{"WithReadMaxBytes", []connecthttp.Option{connecthttp.WithReadMaxBytes(1024)}, 2048},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := startEnv(t, envConfig{mountOpts: tt.opts, methods: []connect.Method{unaryMethod(specUnary, echo)}})
			_, err := callUnary(t.Context(), e.client(protoGRPC), specUnary, strings.Repeat("x", tt.size))
			if connect.CodeOf(err) != connect.CodeResourceExhausted {
				t.Fatalf("код %v, want ResourceExhausted (%v)", connect.CodeOf(err), err)
			}
			if rec := e.accessLog(t); rec["code"] != "RESOURCE_EXHAUSTED" || rec["level"] != "WARN" {
				t.Errorf("access-log: %v", rec)
			}
		})
	}
}

// tenantPropagator — собственный пропагатор сервиса: переносит X-Tenant.
type tenantPropagator struct{}

type tenantKey struct{}

func (tenantPropagator) Inject(context.Context, propagation.TextMapCarrier) {}
func (tenantPropagator) Extract(ctx context.Context, c propagation.TextMapCarrier) context.Context {
	if v := c.Get("X-Tenant"); v != "" {
		return context.WithValue(ctx, tenantKey{}, v)
	}
	return ctx
}
func (tenantPropagator) Fields() []string { return []string{"X-Tenant"} }

// TestPropagatorVisibleInHandler: значение собственного пропагатора (Extract
// ядра) видно в обработчике Connect по Connect и по gRPC; при
// IgnoreRemoteContext — не видно.
func TestPropagatorVisibleInHandler(t *testing.T) {
	t.Parallel()
	for _, ignore := range []bool{false, true} {
		for _, p := range allProtocols {
			t.Run(string(p)+map[bool]string{false: "", true: "/IgnoreRemoteContext"}[ignore], func(t *testing.T) {
				t.Parallel()
				e := startEnv(t, envConfig{
					cfg:      httpserver.Config{IgnoreRemoteContext: ignore},
					httpOpts: []httpserver.Option{httpserver.WithPropagator(tenantPropagator{})},
					methods: []connect.Method{unaryMethod(specUnary, func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						v, _ := ctx.Value(tenantKey{}).(string)
						return wrapperspb.String(v), nil
					})},
				})
				ctx, info := connect.NewClientContext(t.Context())
				info.RequestHeader().Set("X-Tenant", "acme")
				res, err := callUnary(ctx, e.client(p), specUnary, "x")
				if err != nil {
					t.Fatal(err)
				}
				want := "acme"
				if ignore {
					want = ""
				}
				if res.GetValue() != want {
					t.Errorf("значение в обработчике %q, want %q", res.GetValue(), want)
				}
			})
		}
	}
}

func TestCORSPreflight(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{
		cfg:      httpserver.Config{CORS: httpserver.CORSConfig{AllowedOrigins: []string{"https://app.example"}}},
		httpOpts: []httpserver.Option{httpserver.WithCORSHeaders(connectx.CORSAllowedHeaders(), connectx.CORSExposedHeaders())},
		methods:  []connect.Method{unaryMethod(specUnary, echo)},
	})
	req, err := http.NewRequestWithContext(t.Context(), http.MethodOptions, e.base+procUnary, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", "https://app.example")
	req.Header.Set("Access-Control-Request-Method", http.MethodPost)
	req.Header.Set("Access-Control-Request-Headers", "connect-protocol-version,content-type,x-grpc-web")
	resp, err := h1Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	allowed := strings.ToLower(resp.Header.Get("Access-Control-Allow-Headers"))
	for _, h := range []string{"connect-protocol-version", "content-type", "x-grpc-web", "grpc-timeout"} {
		if !strings.Contains(allowed, h) {
			t.Errorf("Access-Control-Allow-Headers %q без %s", allowed, h)
		}
	}

	// Обычный ответ открывает заголовки статуса gRPC-Web.
	post, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.base+procUnary, bytes.NewReader([]byte("{}")))
	if err != nil {
		t.Fatal(err)
	}
	post.Header.Set("Origin", "https://app.example")
	post.Header.Set("Content-Type", "application/json")
	resp, err = h1Client().Do(post)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if exposed := resp.Header.Get("Access-Control-Expose-Headers"); !strings.Contains(exposed, "Grpc-Status") {
		t.Errorf("Access-Control-Expose-Headers %q без Grpc-Status", exposed)
	}
}

func TestCORSHeaderLists(t *testing.T) {
	t.Parallel()
	allowed := []string{"Content-Type", "Connect-Protocol-Version", "Connect-Timeout-Ms", "Grpc-Timeout", "X-Grpc-Web", "X-User-Agent"}
	exposed := []string{"Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin"}
	if got := connectx.CORSAllowedHeaders(); !slices.Equal(got, allowed) {
		t.Errorf("CORSAllowedHeaders() = %v", got)
	}
	if got := connectx.CORSExposedHeaders(); !slices.Equal(got, exposed) {
		t.Errorf("CORSExposedHeaders() = %v", got)
	}
	// Срез — копия: правка вызывающим не меняет следующий результат.
	connectx.CORSAllowedHeaders()[0] = "X"
	if connectx.CORSAllowedHeaders()[0] != "Content-Type" {
		t.Error("CORSAllowedHeaders отдаёт общий срез")
	}
}

func TestMountNilPanics(t *testing.T) {
	t.Parallel()
	srv, err := httpserver.New(httpserver.Config{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	for name, fn := range map[string]func(){
		"nil server": func() { connectx.Mount(nil, connectx.NewServer()) },
		"nil cs":     func() { connectx.Mount(srv, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if recover() == nil {
					t.Error("нет паники")
				}
			}()
			fn()
		})
	}
}
