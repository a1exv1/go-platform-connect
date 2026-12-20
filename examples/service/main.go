// Command service — пример сервиса на go-platform-core, go-platform-httpserver
// и go-platform-connect: унарные процедуры и серверный стрим по Connect, gRPC
// и gRPC-Web, перевод доменной ошибки, перехватчик проверки ключа,
// grpc.health.v1 (Check и Watch) и debug-сервер с пробами.
//
// Тест полного цикла в main_test.go — условие выпуска go-platform-connect.
package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/grpchealth/v2"
	"go.opentelemetry.io/otel/propagation"

	"github.com/a1exv1/go-platform-core/health"
	"github.com/a1exv1/go-platform-core/lifecycle"

	connectx "github.com/a1exv1/go-platform-connect"
	examplev1 "github.com/a1exv1/go-platform-connect/examples/gen/example/v1"
	"github.com/a1exv1/go-platform-connect/examples/gen/example/v1/examplev1connect"
	httpserver "github.com/a1exv1/go-platform-httpserver"
)

// config — конфигурация сервиса. В настоящем сервисе её читают из окружения
// (теги env у httpserver.Config, префиксы HTTP_ и DEBUG_).
type config struct {
	HTTP  httpserver.Config
	Debug httpserver.Config
	// DrainDelay и ShutdownTimeout: нуль — значения lifecycle.ServicePreset.
	DrainDelay      time.Duration
	ShutdownTimeout time.Duration
	// APIKey — ключ клиентов сервиса (перехватчик проверки ключа).
	APIKey string

	slow slowGate // только для теста
}

// slowGate управляет процедурой Slow из теста: entered получает сигнал, когда
// запрос дошёл до обработчика, release отпускает его. Нулевое значение — Slow
// отвечает сразу.
type slowGate struct {
	entered chan<- struct{}
	release <-chan struct{}
}

func main() {
	os.Exit(mainCode())
}

func mainCode() int {
	ctx, stop := lifecycle.NotifyContext(context.Background())
	defer stop()
	if err := run(ctx, config{APIKey: os.Getenv("API_KEY")}, slog.Default(), nil); err != nil {
		slog.ErrorContext(ctx, "service stopped with error", slog.Any("err", err))
		return 1
	}
	return 0
}

// run собирает сервис и работает до отмены ctx. onStarted (может быть nil)
// получает адреса публичного и debug-сервера после запуска всех компонентов.
func run(ctx context.Context, cfg config, log *slog.Logger, onStarted func(httpAddr, debugAddr net.Addr)) error {
	prop := propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{}, tenantPropagator{})

	hl := health.New(health.WithLogger(log))
	dbg, err := httpserver.NewDebug(cfg.Debug, hl, nil, httpserver.WithLogger(log))
	if err != nil {
		return fmt.Errorf("debug server: %w", err)
	}
	srv, err := httpserver.New(cfg.HTTP,
		httpserver.WithLogger(log),
		httpserver.WithPropagator(prop),
		// Заголовки протоколов в CORS — при непустом HTTP_CORS_ALLOWED_ORIGINS.
		httpserver.WithCORSHeaders(connectx.CORSAllowedHeaders(), connectx.CORSExposedHeaders()),
	)
	if err != nil {
		return fmt.Errorf("http server: %w", err)
	}

	cs := connectx.NewServer(
		connectx.WithLogger(log),
		connectx.WithErrorMapper(mapError),
		connectx.WithInterceptors(apiKeyInterceptor(cfg.APIKey)),
	)
	examplev1connect.RegisterOrdersServiceHandler(cs, &ordersService{slow: cfg.slow})
	connectx.RegisterHealth(cs, hl)
	connectx.Mount(srv, cs) // после всех регистраций

	opts := []lifecycle.Option{
		lifecycle.ServicePreset(),
		lifecycle.WithLogger(log),
		lifecycle.OnStarted(hl.MarkStarted),
		lifecycle.OnShutdown(hl.MarkShuttingDown), // /readyz 503, Watch — NOT_SERVING
		lifecycle.OnShutdown(srv.Drain),
	}
	if cfg.DrainDelay > 0 {
		opts = append(opts, lifecycle.WithDrainDelay(cfg.DrainDelay))
	}
	if cfg.ShutdownTimeout > 0 {
		opts = append(opts, lifecycle.WithShutdownTimeout(cfg.ShutdownTimeout))
	}
	if onStarted != nil {
		opts = append(opts, lifecycle.OnStarted(func() { onStarted(srv.Addr(), dbg.Addr()) }))
	}
	app := lifecycle.New(opts...)
	// Debug-сервер — первым: останавливается последним, пробы отвечают до конца остановки.
	app.Add("debug", dbg)
	app.Add("http", srv)
	if err := app.Run(ctx); err != nil {
		return fmt.Errorf("app: %w", err)
	}
	return nil
}

// errOrderNotFound — доменная ошибка: обработчик о кодах RPC не знает.
var errOrderNotFound = errors.New("order not found")

// mapError — единственное место перевода доменных ошибок в ответ клиенту.
// nil — «не моя ошибка»: клиент получит Internal без сообщения.
func mapError(_ context.Context, err error) *connect.Error {
	if errors.Is(err, errOrderNotFound) {
		return connect.NewError(connect.CodeNotFound, "order not found")
	}
	return nil
}

// apiKeyInterceptor — место проверки подлинности: ключ в заголовке
// X-Api-Key. Health открыт: его вызывают балансировщики и клиенты grpc-go.
func apiKeyInterceptor(key string) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if key == "" || strings.HasPrefix(spec.Procedure, "/"+grpchealth.HealthV1ServiceName+"/") {
				return next(ctx, spec, stream)
			}
			info, ok := connect.CallInfoForServerContext(ctx)
			// Сравнение за постоянное время: время ответа не выдаёт префикс ключа.
			if !ok || subtle.ConstantTimeCompare([]byte(info.RequestHeader().Get("X-Api-Key")), []byte(key)) != 1 {
				return connect.NewError(connect.CodeUnauthenticated, "invalid api key")
			}
			return next(ctx, spec, stream)
		}
	}
}

// ordersService реализует сгенерированный examplev1connect.OrdersServiceHandler.
type ordersService struct {
	slow slowGate
}

func (*ordersService) GetOrder(ctx context.Context, req *examplev1.GetOrderRequest) (*examplev1.GetOrderResponse, error) {
	if req.GetId() != "42" {
		return nil, fmt.Errorf("orders: get %q: %w", req.GetId(), errOrderNotFound)
	}
	return &examplev1.GetOrderResponse{Id: req.GetId(), Status: "paid", Tenant: tenantFromContext(ctx)}, nil
}

func (s *ordersService) Slow(ctx context.Context, _ *examplev1.SlowRequest) (*examplev1.SlowResponse, error) {
	if s.slow.entered != nil {
		select {
		case s.slow.entered <- struct{}{}:
		case <-ctx.Done():
			return nil, fmt.Errorf("slow: %w", ctx.Err())
		}
	}
	if s.slow.release != nil {
		select {
		case <-s.slow.release:
		case <-ctx.Done():
			return nil, fmt.Errorf("slow: %w", ctx.Err())
		}
	}
	return &examplev1.SlowResponse{Status: "done"}, nil
}

// WatchOrders отправляет событие сразу и затем ждёт: стрим живёт, пока
// клиент не уйдёт или сервер не начнёт остановку (ctx отменяет адаптер).
func (*ordersService) WatchOrders(ctx context.Context, _ *examplev1.WatchOrdersRequest, stream examplev1connect.OrdersServiceWatchOrdersServerStream) error {
	if err := stream.Send(&examplev1.WatchOrdersResponse{Id: "42", Status: "paid"}); err != nil {
		return fmt.Errorf("watch orders: %w", err)
	}
	<-ctx.Done()
	return fmt.Errorf("watch orders: %w", ctx.Err())
}

// tenantPropagator — собственный пропагатор сервиса: переносит X-Tenant.
// Ядро вызывает Extract для каждого входящего запроса.
type tenantPropagator struct{}

type tenantKey struct{}

func (tenantPropagator) Inject(ctx context.Context, c propagation.TextMapCarrier) {
	if v := tenantFromContext(ctx); v != "" {
		c.Set("X-Tenant", v)
	}
}

func (tenantPropagator) Extract(ctx context.Context, c propagation.TextMapCarrier) context.Context {
	if v := c.Get("X-Tenant"); v != "" {
		return context.WithValue(ctx, tenantKey{}, v)
	}
	return ctx
}

func (tenantPropagator) Fields() []string { return []string{"X-Tenant"} }

func tenantFromContext(ctx context.Context) string {
	v, _ := ctx.Value(tenantKey{}).(string)
	return v
}
