package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/grpchealth/v2"

	examplev1 "github.com/a1exv1/go-platform-connect/examples/gen/example/v1"
	"github.com/a1exv1/go-platform-connect/examples/gen/example/v1/examplev1connect"
)

// waitTimeout — общий предел ожидания внешнего состояния в тесте.
const waitTimeout = 10 * time.Second

const apiKey = "demo-key"

// headerClient добавляет заголовки к каждому запросу: ключ клиента и значение
// собственного пропагатора.
type headerClient struct {
	client *http.Client
	header http.Header
}

func (c headerClient) Do(r *http.Request) (*http.Response, error) {
	for k, v := range c.header {
		r.Header[k] = v
	}
	return c.client.Do(r) //nolint:wrapcheck // транспорт теста
}

// newHTTPClient — клиент с заданными протоколами и своим пулом соединений.
func newHTTPClient(t *testing.T, h2c bool) *http.Client {
	t.Helper()
	var p http.Protocols
	if h2c {
		p.SetUnencryptedHTTP2(true)
	} else {
		p.SetHTTP1(true)
	}
	c := &http.Client{Transport: &http.Transport{Protocols: &p}}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

type protocol string

const (
	protoConnect protocol = "connect"
	protoGRPC    protocol = "grpc"
	protoGRPCWeb protocol = "grpcweb"
)

// newConnectClient — клиент connect протокола p; gRPC — по h2c.
func newConnectClient(t *testing.T, base string, p protocol, header http.Header) *connect.Client {
	t.Helper()
	var opts []connecthttp.Option
	switch p {
	case protoGRPC:
		opts = append(opts, connecthttp.WithGRPC())
	case protoGRPCWeb:
		opts = append(opts, connecthttp.WithGRPCWeb())
	}
	hc := headerClient{client: newHTTPClient(t, p == protoGRPC), header: header}
	return connect.NewClient(connecthttp.NewTransport(hc, base, opts...))
}

func authHeader() http.Header {
	return http.Header{"X-Api-Key": {apiKey}, "X-Tenant": {"acme"}}
}

// TestFullCycle — условие выпуска: сервис на core, httpserver и connectx
// отвечает по Connect, gRPC и gRPC-Web; при сигнале остановки подписчик Watch
// сразу получает NOT_SERVING, /readyz отвечает 503, открытый стрим
// завершается, а унарный вызов дорабатывает.
func TestFullCycle(t *testing.T) {
	t.Parallel()

	slowEntered := make(chan struct{})
	slowRelease := make(chan struct{})
	cfg := config{
		DrainDelay:      100 * time.Millisecond,
		ShutdownTimeout: waitTimeout,
		APIKey:          apiKey,
		slow:            slowGate{entered: slowEntered, release: slowRelease},
	}
	cfg.HTTP.Addr = "127.0.0.1:0"
	cfg.Debug.Addr = "127.0.0.1:0"

	type addrs struct{ http, debug net.Addr }
	started := make(chan addrs, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runErr := make(chan error, 1)
	go func() {
		runErr <- run(ctx, cfg, slog.New(slog.DiscardHandler), func(httpAddr, debugAddr net.Addr) {
			started <- addrs{httpAddr, debugAddr}
		})
	}()
	var a addrs
	select {
	case a = <-started:
	case err := <-runErr:
		t.Fatalf("run вернулся до запуска: %v", err)
	case <-time.After(waitTimeout):
		t.Fatal("сервис не запустился")
	}
	base := "http://" + a.http.String()
	debugBase := "http://" + a.debug.String()

	// 1. Запросы по трём протоколам: ответ, значение пропагатора, перевод
	// доменной ошибки, проверка ключа.
	for _, p := range []protocol{protoConnect, protoGRPC, protoGRPCWeb} {
		orders := examplev1connect.NewOrdersServiceClient(newConnectClient(t, base, p, authHeader()))
		res, err := orders.GetOrder(t.Context(), &examplev1.GetOrderRequest{Id: "42"})
		if err != nil || res.GetStatus() != "paid" || res.GetTenant() != "acme" {
			t.Fatalf("%s GetOrder: %v, %v", p, res, err)
		}
		_, err = orders.GetOrder(t.Context(), &examplev1.GetOrderRequest{Id: "7"})
		var ce *connect.Error
		if connect.CodeOf(err) != connect.CodeNotFound || !errors.As(err, &ce) || ce.Message() != "order not found" {
			t.Fatalf("%s GetOrder неизвестного: %v, want NotFound \"order not found\"", p, err)
		}
		anon := examplev1connect.NewOrdersServiceClient(newConnectClient(t, base, p, nil))
		if _, err := anon.GetOrder(t.Context(), &examplev1.GetOrderRequest{Id: "42"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("%s без ключа: %v, want Unauthenticated", p, err)
		}
	}

	// 2. Открытый стрим, подписка Watch и активный унарный вызов.
	grpcOrders := examplev1connect.NewOrdersServiceClient(newConnectClient(t, base, protoGRPC, authHeader()))
	stream, err := grpcOrders.WatchOrders(t.Context(), &examplev1.WatchOrdersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if ev, err := stream.Receive(); err != nil || ev.GetId() != "42" {
		t.Fatalf("первое событие стрима: %v, %v", ev, err)
	}
	healthClient := grpchealth.NewClient(newConnectClient(t, base, protoGRPC, nil))
	watch := healthClient.Watch(t.Context(), &grpchealth.CheckRequest{Service: examplev1connect.OrdersServiceName})
	if ev := <-watch; ev.Err != nil || ev.Response.Status != grpchealth.StatusServing {
		t.Fatalf("первый ответ Watch: %+v", ev)
	}
	slowDone := make(chan error, 1)
	go func() {
		res, err := grpcOrders.Slow(context.Background(), &examplev1.SlowRequest{})
		if err == nil && res.GetStatus() != "done" {
			err = io.ErrUnexpectedEOF
		}
		slowDone <- err
	}()
	<-slowEntered

	// 3. Сигнал остановки.
	cancel()

	// 4. Watch получает NOT_SERVING сразу (MarkShuttingDown в OnShutdown).
	select {
	case ev := <-watch:
		if ev.Err != nil || ev.Response.Status != grpchealth.StatusNotServing {
			t.Fatalf("Watch после сигнала: %+v", ev)
		}
	case <-time.After(waitTimeout):
		t.Fatal("Watch не получил NOT_SERVING")
	}

	// 5. /readyz — 503: MarkShuttingDown уже вызван, debug-сервер работает.
	if code := getStatus(t, debugBase+"/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz %d, want 503", code)
	}

	// 6. Стрим завершается в начале Stop, пока унарный вызов ещё работает.
	if _, err := stream.Receive(); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("стрим после остановки: %v, want Canceled", err)
	}
	select {
	case err := <-slowDone:
		t.Fatalf("унарный вызов завершился раньше, чем его отпустили: %v", err)
	default:
	}

	// 7. Унарный вызов дорабатывает, сервис останавливается без ошибки.
	close(slowRelease)
	if err := <-slowDone; err != nil {
		t.Fatalf("унарный вызов не доработал: %v", err)
	}
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(waitTimeout):
		t.Fatal("сервис не остановился")
	}
}

func getStatus(t *testing.T, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := newHTTPClient(t, false).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}
