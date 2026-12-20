package connectx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"

	"connectrpc.com/connect/v2"
)

// mapperPanicMessage — сообщение записи о панике маппера ошибок.
const mapperPanicMessage = "connect error mapper panic"

// errorsInterceptor переводит ошибку обработчика в ответ клиенту. Возвращает
// только *connect.Error, созданную сервисом, или код без сообщения: ни одна
// внутренняя ошибка клиенту не уходит, в том числе текст ошибок потока,
// которые создаёт connect-go. Порядок шагов — спецификация, раздел
// «Цепочка перехватчиков».
func errorsInterceptor(o *options) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			ts := &trackedStream{ServerStream: stream}
			err := next(ctx, spec, ts)
			if err == nil {
				return nil
			}
			return translate(ctx, o, spec, ts.strip(err))
		}
	}
}

// trackedStream запоминает ошибки Receive и Send. Их создаёт connect-go из
// внутренних ошибок (чтение тела, кодек): сообщение бывает с адресом пода или
// текстом кодека, и клиенту уходит только код. Receive и Send могут идти
// одновременно.
type trackedStream struct {
	connect.ServerStream

	mu   sync.Mutex
	errs []streamErr
}

type streamErr struct {
	err     error
	receive bool
}

func (s *trackedStream) Receive(msg any) error {
	err := s.ServerStream.Receive(msg)
	s.track(err, true)
	return err //nolint:wrapcheck // ошибка потока возвращается как есть, перевод — в strip
}

func (s *trackedStream) Send(msg any) error {
	err := s.ServerStream.Send(msg)
	s.track(err, false)
	return err //nolint:wrapcheck // ошибка потока возвращается как есть, перевод — в strip
}

func (s *trackedStream) SendHeaders() error {
	err := s.ServerStream.SendHeaders()
	s.track(err, false)
	return err //nolint:wrapcheck // ошибка потока возвращается как есть, перевод — в strip
}

func (s *trackedStream) track(err error, receive bool) {
	if err == nil || errors.Is(err, io.EOF) {
		return
	}
	s.mu.Lock()
	s.errs = append(s.errs, streamErr{err: err, receive: receive})
	s.mu.Unlock()
}

// strip заменяет *connect.Error, пришедшую из потока, кодом без сообщения;
// исходная ошибка остаётся причиной. Исключение — ошибки Receive о данных
// самого клиента (InvalidArgument: не разобрать сообщение; ResourceExhausted:
// превышен лимит): их сообщение клиенту полезно и внутреннего не содержит.
func (s *trackedStream) strip(err error) error {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok || ce == nil || ce.IsRemote() {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, se := range s.errs {
		if !errors.Is(err, se.err) {
			continue
		}
		if se.receive && (ce.Code() == connect.CodeInvalidArgument || ce.Code() == connect.CodeResourceExhausted) {
			return err
		}
		return connect.NewError(ce.Code(), "").WithCause(err) //nolint:wrapcheck // WithCause и есть обёртка
	}
	return err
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
	if !errors.Is(mapped, err) {
		mapped = mapped.WithCause(err) // своя причина маппера сохраняется рядом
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
