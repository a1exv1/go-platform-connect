package connectx_test

import (
	"context"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/grpchealth/v2"

	"github.com/a1exv1/go-platform-core/health"

	connectx "github.com/a1exv1/go-platform-connect"
)

// TestHealthOverNetwork — grpc.health.v1 через настоящий сервер ядра: Check,
// Watch с общим опросом (Spec процедуры заполняет транспорт connecthttp),
// NOT_SERVING по MarkShuttingDown, завершение Watch по Stop.
func TestHealthOverNetwork(t *testing.T) {
	t.Parallel()
	for _, p := range allProtocols {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			h := health.New(health.WithLogger(slog.New(slog.DiscardHandler)))
			var runs atomic.Int64
			h.AddReadiness(health.CheckFunc("dep", func(context.Context) error {
				runs.Add(1)
				return nil
			}))
			e := startEnv(t, envConfig{
				methods: []connect.Method{unaryMethod(specUnary, echo)},
				setup: func(cs *connect.Server) {
					connectx.RegisterHealth(cs, h, connectx.WithHealthPollInterval(time.Hour))
				},
			})
			h.MarkStarted()
			client := grpchealth.NewClient(e.client(p))

			for _, svc := range []string{"", testService} {
				res, err := client.Check(t.Context(), &grpchealth.CheckRequest{Service: svc})
				if err != nil || res.Status != grpchealth.StatusServing {
					t.Fatalf("Check(%q) = %v, %v", svc, res, err)
				}
			}
			if _, err := client.Check(t.Context(), &grpchealth.CheckRequest{Service: "x.Unknown"}); connect.CodeOf(err) != connect.CodeNotFound {
				t.Fatalf("Check неизвестного: %v", err)
			}

			const n = 5
			before := runs.Load()
			var events []<-chan grpchealth.WatchEvent
			for range n {
				ch := client.Watch(t.Context(), &grpchealth.CheckRequest{})
				ev := <-ch
				if ev.Err != nil || ev.Response.Status != grpchealth.StatusServing {
					t.Fatalf("первый ответ Watch: %+v", ev)
				}
				events = append(events, ch)
			}
			if got := runs.Load() - before; got != 1 {
				t.Errorf("%d подписчиков Watch: прогонов %d, want 1", n, got)
			}

			h.MarkShuttingDown()
			for _, ch := range events {
				if ev := <-ch; ev.Err != nil || ev.Response.Status != grpchealth.StatusNotServing {
					t.Fatalf("после MarkShuttingDown: %+v", ev)
				}
			}
			// Бюджет Stop велик: если Watch держится до общей отмены ctx перед
			// дедлайном, Stop вернётся через ~29s, а не сразу (стрим должен
			// завершиться по Stopping в начале Stop).
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			stopStart := time.Now()
			if err := e.srv.Stop(ctx); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if d := time.Since(stopStart); d > 10*time.Second {
				t.Fatalf("Stop занял %v: Watch не завершился по Stopping", d)
			}
			for _, ch := range events {
				for ev := range ch { // канал закрывается: стрим завершён
					if ev.Err == nil {
						t.Errorf("лишний ответ после Stop: %+v", ev)
					}
				}
			}
		})
	}
}

// TestRegisterHealthAfterMount: процедуры, зарегистрированные после Mount, не
// смонтированы — сервер отвечает 404, а не молча обслуживает.
func TestRegisterHealthAfterMount(t *testing.T) {
	t.Parallel()
	h := health.New()
	h.MarkStarted()
	e := startEnvLateHealth(t, h)
	_, err := grpchealth.NewClient(e.client(protoConnect)).Check(t.Context(), &grpchealth.CheckRequest{})
	if connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("Check после позднего RegisterHealth: %v, want Unimplemented (HTTP 404)", err)
	}
	rec := e.accessLog(t)
	if rec["status"] != float64(http.StatusNotFound) {
		t.Errorf("статус %v, want 404", rec["status"])
	}
}

// startEnvLateHealth монтирует сервер и только потом вызывает RegisterHealth.
func startEnvLateHealth(t *testing.T, h *health.Health) *env {
	t.Helper()
	var cs *connect.Server
	e := startEnv(t, envConfig{
		methods: []connect.Method{unaryMethod(specUnary, echo)},
		setup:   func(s *connect.Server) { cs = s },
	})
	connectx.RegisterHealth(cs, h) // после Mount: не смонтировано
	return e
}
