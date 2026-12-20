package connectx

import (
	"context"
	"log/slog"

	"connectrpc.com/connect/v2"
)

// Option настраивает NewServer.
type Option func(*options)

type options struct {
	logger       *slog.Logger
	mapper       func(ctx context.Context, err error) *connect.Error
	interceptors []connect.ServerInterceptor
}

func defaultOptions() options {
	return options{logger: slog.Default()}
}

// WithErrorMapper задаёт перевод доменных ошибок сервиса в ответ клиенту.
// Маппер получает ошибку, которую не перевёл сам адаптер (не *connect.Error
// сервиса и не отмена ctx запроса), в том числе удалённую ошибку исходящего
// вызова. nil-результат — «не моя ошибка»: клиент получит Internal без
// сообщения. Что вернул маппер, то уходит клиенту, включая сообщение и
// детали, даже с кодом Internal или Unknown: это явное решение сервиса.
// Исходная ошибка становится причиной (WithCause) и попадает только в
// access-log. Результат, помеченный IsRemote, и паника маппера — Internal
// без сообщения. nil-функция — паника.
func WithErrorMapper(fn func(ctx context.Context, err error) *connect.Error) Option {
	if fn == nil {
		panic("connectx: WithErrorMapper: nil mapper")
	}
	return func(o *options) { o.mapper = fn }
}

// WithInterceptors добавляет перехватчики сервиса (проверка подлинности,
// валидация). Они идут внутри платформенной цепочки — после итога, перевода
// ошибок и восстановления после паники — в порядке передачи; повторные вызовы
// дописывают. nil-элемент — паника.
func WithInterceptors(interceptors ...connect.ServerInterceptor) Option {
	for _, i := range interceptors {
		if i == nil {
			panic("connectx: WithInterceptors: nil interceptor")
		}
	}
	return func(o *options) { o.interceptors = append(o.interceptors, interceptors...) }
}

// WithLogger задаёт логгер для стеков паник обработчиков и маппера (Error).
// nil — slog.Default(). Access-log пишет ядро своим логгером.
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l == nil {
			l = slog.Default()
		}
		o.logger = l
	}
}
