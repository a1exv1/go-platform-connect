package connectx

import (
	"context"
	"net/http"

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
// обрывают, — а их ctx отменяется, когда закрывается httpserver.Stopping:
// клиент получает Canceled и переподключается к другому поду. Унарные
// вызовы дорабатывают в бюджете Stop.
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
	for spec := range cs.Specs() {
		if spec.StreamType != connect.StreamTypeUnary {
			streaming[spec.Procedure] = true
		}
	}
	connecthttp.Mount(mountMux{srv: srv, streaming: streaming}, cs, opts...)
}

// mountMux решает по шаблону, стриминговая ли процедура.
type mountMux struct {
	srv       *httpserver.Server
	streaming map[string]bool
}

func (m mountMux) Handle(pattern string, h http.Handler) {
	if m.streaming[pattern] {
		h = httpserver.LongLived(cancelOnStopping(h))
	}
	m.srv.Handle(pattern, h)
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
