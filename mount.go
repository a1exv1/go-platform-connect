package connectx

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	httpserver "github.com/a1exv1/go-platform-httpserver"
)

// Mount монтирует процедуры cs на сервер ядра (connecthttp.Mount): шаблон на
// каждую процедуру и запасной шаблон на каждый сервис (/pkg.Svc/ —
// неизвестные процедуры). Connect, gRPC и gRPC-Web — на одном порту.
//
// Стриминговые процедуры (по cs.Specs()) оборачиваются в
// httpserver.LongLived — дедлайны сервера (ReadTimeout, WriteTimeout) их не
// обрывают, — а их ctx отменяется, когда закрывается httpserver.Stopping.
// Код, который получит клиент, решает обработчик: вернув ошибку ctx, он даст
// Canceled, а Watch health завершается чисто (OK). Клиент переподключается к
// другому поду. Унарные вызовы дорабатывают в бюджете Stop.
//
// Ошибку gRPC и gRPC-Web, которую транспорт отдал до перехватчиков (неверный
// или истёкший Grpc-Timeout, неизвестное сжатие), Mount сообщает ядру по
// заголовку Grpc-Status: итог и атрибуты rpc.* есть и у неё.
//
// Mount вызывается после регистрации всех процедур, в том числе
// RegisterHealth, и до srv.Start: процедура, зарегистрированная позже, не
// смонтирована, и сервер ответит на неё 404. opts — опции connecthttp
// (лимиты, сжатие, кодеки). nil srv или cs — паника.
func Mount(srv *httpserver.Server, cs *connect.Server, opts ...connecthttp.Option) {
	if srv == nil || cs == nil {
		panic("connectx: Mount: nil server")
	}
	streaming := map[string]bool{}
	known := map[string]bool{}
	for spec := range cs.Specs() {
		known[spec.Procedure] = true
		if spec.StreamType != connect.StreamTypeUnary {
			streaming[spec.Procedure] = true
		}
	}
	connecthttp.Mount(mountMux{srv: srv, streaming: streaming, known: known}, cs, opts...)
}

// mountMux решает по шаблону, стриминговая ли процедура, и досообщает итог
// ошибок транспорта.
type mountMux struct {
	srv       *httpserver.Server
	streaming map[string]bool
	known     map[string]bool
}

func (m mountMux) Handle(pattern string, h http.Handler) {
	if m.streaming[pattern] {
		h = cancelOnStopping(h)
	}
	h = recordTransportError(h, m.known)
	if m.streaming[pattern] {
		h = httpserver.LongLived(h)
	}
	m.srv.Handle(pattern, h)
}

// recordedKey — ключ ctx с флагом «итог записан перехватчиком».
type recordedKey struct{}

// markRecorded ставит флаг: цепочка перехватчиков сообщила итог.
func markRecorded(ctx context.Context) {
	if f, ok := ctx.Value(recordedKey{}).(*atomic.Bool); ok {
		f.Store(true)
	}
}

// recordTransportError сообщает итог, если connect-go ответил ошибкой до
// цепочки перехватчиков. Для gRPC и gRPC-Web код — в Grpc-Status (заголовок
// ответа «только трейлеры» или трейлер). Connect с ошибкой до цепочки отвечает
// HTTP-статусом не 200: ядро и так видит сбой по статусу.
func recordTransportError(h http.Handler, known map[string]bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var recorded atomic.Bool
		h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), recordedKey{}, &recorded)))
		if recorded.Load() {
			return
		}
		status := w.Header().Get("Grpc-Status")
		if status == "" {
			status = w.Header().Get(http.TrailerPrefix + "Grpc-Status")
		}
		n, err := strconv.ParseUint(status, 10, 32)
		if err != nil || n == 0 {
			return
		}
		protocol := connect.ProtocolNameGRPC
		if strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc-web") {
			protocol = connect.ProtocolNameGRPCWeb
		}
		msg := w.Header().Get("Grpc-Message")
		if msg == "" {
			msg = w.Header().Get(http.TrailerPrefix + "Grpc-Message")
		}
		if decoded, err := url.PathUnescape(msg); err == nil {
			msg = decoded
		}
		cerr := connect.NewError(connect.Code(n), msg) //nolint:gosec // код из grpc-status, n ≤ MaxUint32
		record(r.Context(), known[r.URL.Path], r.URL.Path, protocol, cerr)
	})
}

// cancelOnStopping отменяет ctx запроса, когда сервер начал Stop.
func cancelOnStopping(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stopping := httpserver.Stopping(r.Context())
		if stopping == nil { // без цепочки ядра
			h.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		go func() {
			select {
			case <-stopping:
				cancel()
			case <-ctx.Done():
			}
		}()
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}
