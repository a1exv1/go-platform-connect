package connectx

import (
	"context"
	"sync"

	"connectrpc.com/connect/v2"
)

// NewServer возвращает connect.Server с платформенной цепочкой перехватчиков,
// снаружи внутрь: итог RPC для ядра (httpserver.SetOutcome, атрибуты rpc.* в
// спане ядра), перевод ошибок, восстановление после паники, перехватчики
// сервиса (WithInterceptors), обработчик.
//
// Неизвестная процедура известного сервиса отвечает Unimplemented через ту
// же цепочку (SetUnknownHandler), поэтому её итог тоже виден ядру. Сервис,
// которому нужен свой обработчик неизвестных процедур, ставит его
// cs.SetUnknownHandler после NewServer.
//
// Процедуры регистрируются сгенерированным Register<Svc>Handler(cs, impl) до
// Mount.
func NewServer(opts ...Option) *connect.Server {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	reg := &registry{}
	chain := make([]connect.ServerInterceptor, 0, 3+len(o.interceptors))
	chain = append(chain, outcomeInterceptor(reg), errorsInterceptor(&o), recoverInterceptor(o.logger))
	chain = append(chain, o.interceptors...)
	cs := connect.NewServer(chain...)
	reg.server = cs
	cs.SetUnknownHandler(unknownProcedure)
	return cs
}

// registry — процедуры и сервисы сервера, известные к первому вызову.
// Регистрация заканчивается до обслуживания (connect.Server.Register нельзя
// вызывать одновременно с Call), поэтому набор строится один раз.
type registry struct {
	server     *connect.Server
	once       sync.Once
	procedures map[string]struct{}
	services   map[string]struct{}
}

func (r *registry) load() {
	r.once.Do(func() {
		r.procedures = map[string]struct{}{}
		r.services = map[string]struct{}{}
		for spec := range r.server.Specs() {
			r.procedures[spec.Procedure] = struct{}{}
			r.services[serviceOf(spec.Procedure)] = struct{}{}
		}
	})
}

// has сообщает, зарегистрирована ли процедура.
func (r *registry) has(procedure string) bool {
	r.load()
	_, ok := r.procedures[procedure]
	return ok
}

// unknownProcedure отвечает на процедуру, которой нет на сервере, как
// connect.Server по умолчанию, но через цепочку перехватчиков.
func unknownProcedure(_ context.Context, spec connect.Spec, _ connect.ServerStream) error {
	return connect.Errorf(connect.CodeUnimplemented, "procedure %q not registered", spec.Procedure)
}
