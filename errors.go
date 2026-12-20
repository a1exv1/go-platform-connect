package connectx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"

	"connectrpc.com/connect/v2"
)

// mapperPanicMessage — сообщение записи о панике маппера ошибок.
const mapperPanicMessage = "connect error mapper panic"

// errorsInterceptor переводит ошибку обработчика в ответ клиенту. Возвращает
// только *connect.Error, созданную сервисом, или код без сообщения: ни одна
// внутренняя ошибка клиенту не уходит. Порядок шагов — спецификация, раздел
// «Цепочка перехватчиков».
func errorsInterceptor(o *options) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			err := next(ctx, spec, stream)
			if err == nil {
				return nil
			}
			return translate(ctx, o, spec, err)
		}
	}
}

func translate(ctx context.Context, o *options, spec connect.Spec, err error) error {
	// 1. *connect.Error сервиса уходит как есть: сообщение и детали автор
	// задал сам. Удалённая (ответ исходящего вызова) — необработанная.
	ce, isConnect := errors.AsType[*connect.Error](err)
	isConnect = isConnect && ce != nil
	if isConnect && !ce.IsRemote() {
		return err
	}
	// 2. Отменён или истёк ctx самого запроса: код по нему, без сообщения.
	// Те же ошибки при живом ctx (таймаут исходящего вызова) — сбой сервиса.
	if ctxErr := ctx.Err(); ctxErr != nil &&
		(isConnect || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return connect.NewError(contextCode(ctxErr), "").WithCause(err) //nolint:wrapcheck // WithCause и есть обёртка
	}
	// 3. Маппер сервиса.
	if mapped := mapError(ctx, o, spec, err); mapped != nil {
		return mapped
	}
	// 4. Внутренний сбой: оригинал — только в access-log через причину.
	return connect.NewError(connect.CodeInternal, "").WithCause(err) //nolint:wrapcheck // WithCause и есть обёртка
}

// mapError вызывает маппер сервиса. Удалённый результат отбрасывается:
// connect-go всё равно не отправил бы его, а итог в логах разошёлся бы с
// ответом. Паника маппера — nil (Internal) и стек в лог.
func mapError(ctx context.Context, o *options, spec connect.Spec, err error) (mapped *connect.Error) {
	if o.mapper == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			o.logger.LogAttrs(ctx, slog.LevelError, mapperPanicMessage,
				slog.String("procedure", spec.Procedure),
				slog.String("panic", fmt.Sprint(r)),
				slog.String("stack", string(debug.Stack())),
			)
			mapped = nil
		}
	}()
	mapped = o.mapper(ctx, err)
	if mapped == nil || mapped.IsRemote() {
		return nil
	}
	if errors.Unwrap(mapped) == nil {
		mapped = mapped.WithCause(err)
	}
	return mapped
}

// contextCode — код для ошибки ctx запроса.
func contextCode(ctxErr error) connect.Code {
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return connect.CodeDeadlineExceeded
	}
	return connect.CodeCanceled
}
