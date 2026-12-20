package connectx_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/a1exv1/go-platform-core/health"
	"github.com/a1exv1/go-platform-core/lifecycle"

	httpserver "github.com/a1exv1/go-platform-httpserver"

	connectx "github.com/a1exv1/go-platform-connect"
)

// Сервис на ядре и адаптере: сгенерированный обработчик, перевод доменных
// ошибок, grpc.health.v1 и остановка стримов вместе с сервером.
func Example() {
	log := slog.Default()
	hl := health.New(health.WithLogger(log))
	srv, err := httpserver.New(httpserver.Config{},
		httpserver.WithLogger(log),
		httpserver.WithCORSHeaders(connectx.CORSAllowedHeaders(), connectx.CORSExposedHeaders()),
	)
	if err != nil {
		panic(err)
	}

	cs := connectx.NewServer(connectx.WithLogger(log), connectx.WithErrorMapper(mapOrdersError))
	// ordersv1connect.RegisterOrdersServiceHandler(cs, svc) — сгенерированный код.
	connectx.RegisterHealth(cs, hl)
	connectx.Mount(srv, cs, connecthttp.WithReadMaxBytes(1<<20)) // после всех регистраций

	app := lifecycle.New(
		lifecycle.ServicePreset(),
		lifecycle.WithLogger(log),
		lifecycle.OnStarted(hl.MarkStarted),
		lifecycle.OnShutdown(hl.MarkShuttingDown), // Watch — NOT_SERVING сразу
		lifecycle.OnShutdown(srv.Drain),
	)
	app.Add("http", srv)
	_ = app // app.Run(ctx) в main
}

var errOrderNotFound = errors.New("order not found")

// mapOrdersError — единственное место перевода доменных ошибок.
func mapOrdersError(_ context.Context, err error) *connect.Error {
	if errors.Is(err, errOrderNotFound) {
		return connect.NewError(connect.CodeNotFound, "order not found")
	}
	return nil // не моя ошибка: клиент получит Internal без сообщения
}

// Обработчик возвращает доменную ошибку, клиент получает код и сообщение,
// которые выбрал маппер; исходная ошибка остаётся причиной для access-log.
func ExampleWithErrorMapper() {
	cs := connectx.NewServer(connectx.WithErrorMapper(mapOrdersError))
	_ = cs

	err := fmt.Errorf("orders: get 42: %w", errOrderNotFound)
	fmt.Println(mapOrdersError(context.Background(), err))
	fmt.Println(mapOrdersError(context.Background(), errors.New("pq: connection refused")) == nil)
	// Output:
	// not_found: order not found
	// true
}

// Health по grpc.health.v1 поверх core/health: Check — свежий прогон
// readiness, Watch — общий опрос раз в интервал, пока есть подписчики.
func ExampleRegisterHealth() {
	hl := health.New()
	cs := connectx.NewServer()
	connectx.RegisterHealth(cs, hl, connectx.WithHealthPollInterval(10*time.Second))
	for spec := range cs.Specs() {
		fmt.Println(spec.Procedure)
	}
	// Output:
	// /grpc.health.v1.Health/Check
	// /grpc.health.v1.Health/Watch
}
