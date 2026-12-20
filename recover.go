package connectx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"

	"connectrpc.com/connect/v2"
)

// panicMessage — сообщение записи о панике обработчика.
const panicMessage = "connect handler panic"

// panicError — значение паники как причина ответа Internal; попадает в
// access-log через Outcome.Err, клиенту не уходит.
type panicError struct{ value any }

func (e panicError) Error() string { return fmt.Sprintf("panic: %v", e.value) }

// recoverInterceptor превращает панику обработчика и перехватчиков сервиса в
// Internal без сообщения; стек — в лог (Error). http.ErrAbortHandler
// пробрасывается без записи: это намеренный обрыв, его обрабатывает ядро.
func recoverInterceptor(logger *slog.Logger) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) (err error) {
			defer func() {
				r := recover()
				if r == nil {
					return
				}
				if e, ok := r.(error); ok && errors.Is(e, http.ErrAbortHandler) {
					panic(r)
				}
				logger.LogAttrs(ctx, slog.LevelError, panicMessage,
					slog.String("procedure", spec.Procedure),
					slog.String("panic", fmt.Sprint(r)),
					slog.String("stack", string(debug.Stack())),
				)
				err = connect.NewError(connect.CodeInternal, "").WithCause(panicError{value: r})
			}()
			return next(ctx, spec, stream)
		}
	}
}
