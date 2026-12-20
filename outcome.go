package connectx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	httpserver "github.com/a1exv1/go-platform-httpserver"
)

// Значения rpc.system.name (semconv v1.45).
const (
	systemConnect = "connectrpc"
	systemGRPC    = "grpc"
)

// otherMethod — rpc.method нераспознанной процедуры (semconv v1.45).
const otherMethod = "_OTHER"

// outcomeInterceptor сообщает ядру итог RPC: HTTP-эквивалент кода, код,
// причину и уровень access-log (httpserver.SetOutcome), а в спан ядра —
// rpc.system.name, rpc.method и rpc.status_code. Внешнее звено: видит
// ошибку уже после перевода, то есть ровно то, что получит клиент.
func outcomeInterceptor(reg *registry) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			err := next(ctx, spec, stream)
			record(ctx, reg, spec, err)
			return err
		}
	}
}

func record(ctx context.Context, reg *registry, spec connect.Spec, err error) {
	var protocol string
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		protocol = info.Protocol
	}
	system := rpcSystem(protocol)

	code := connect.Code(0)
	o := httpserver.Outcome{Status: http.StatusOK}
	switch {
	case err == nil:
	case connecthttp.IsNotModifiedError(err):
		// Connect GET с условным запросом: 304 — успех, а не Unknown.
		o.Status = http.StatusNotModified
	default:
		code = connect.CodeOf(err)
		o = httpserver.Outcome{
			Status: httpStatus(code),
			Code:   statusCodeName(code, system),
			Err:    describe(err),
			Level:  codeLevel(code),
		}
	}
	httpserver.SetOutcome(ctx, o)

	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	name := strings.TrimPrefix(spec.Procedure, "/")
	method := semconv.RPCMethod(name)
	if !reg.has(spec.Procedure) {
		method = semconv.RPCMethod(otherMethod)
		span.SetAttributes(semconv.RPCMethodOriginal(name))
	}
	span.SetAttributes(
		semconv.RPCSystemNameKey.String(system),
		method,
		semconv.RPCStatusCode(statusCodeName(code, system)),
	)
}

// rpcSystem — rpc.system.name по протоколу вызова: Connect — connectrpc,
// gRPC и gRPC-Web — grpc.
func rpcSystem(protocol string) string {
	switch protocol {
	case connect.ProtocolNameGRPC, connect.ProtocolNameGRPCWeb:
		return systemGRPC
	default:
		return systemConnect
	}
}

// statusCodeName — rpc.status_code и error.type (semconv v1.45): имя кода в
// верхнем регистре, как в грамматике кодов gRPC. Единственное различие систем —
// отмена: в gRPC CANCELLED, в Connect CANCELED. 0 — OK.
func statusCodeName(code connect.Code, system string) string {
	switch {
	case code == 0:
		return "OK"
	case code == connect.CodeCanceled && system == systemGRPC:
		return "CANCELLED"
	}
	return strings.ToUpper(code.String())
}

// httpStatus — HTTP-эквивалент кода по спецификации протокола Connect.
func httpStatus(code connect.Code) int {
	switch code {
	case 0:
		return http.StatusOK
	case connect.CodeCanceled:
		return 499
	case connect.CodeInvalidArgument, connect.CodeFailedPrecondition, connect.CodeOutOfRange:
		return http.StatusBadRequest
	case connect.CodeDeadlineExceeded:
		return http.StatusGatewayTimeout
	case connect.CodeNotFound:
		return http.StatusNotFound
	case connect.CodeAlreadyExists, connect.CodeAborted:
		return http.StatusConflict
	case connect.CodePermissionDenied:
		return http.StatusForbidden
	case connect.CodeResourceExhausted:
		return http.StatusTooManyRequests
	case connect.CodeUnimplemented:
		return http.StatusNotImplemented
	case connect.CodeUnavailable:
		return http.StatusServiceUnavailable
	case connect.CodeUnauthenticated:
		return http.StatusUnauthorized
	default: // Unknown, Internal, DataLoss и неизвестные коды
		return http.StatusInternalServerError
	}
}

// codeLevel — уровень access-log: Error для сбоев сервиса, Warn для ошибок
// клиента (в том числе Unimplemented при статусе 501), nil для OK.
func codeLevel(code connect.Code) slog.Leveler {
	switch code {
	case 0:
		return nil
	case connect.CodeCanceled, connect.CodeInvalidArgument, connect.CodeNotFound,
		connect.CodeAlreadyExists, connect.CodePermissionDenied, connect.CodeResourceExhausted,
		connect.CodeFailedPrecondition, connect.CodeAborted, connect.CodeOutOfRange,
		connect.CodeUnimplemented, connect.CodeUnauthenticated:
		return slog.LevelWarn
	default: // Unknown, DeadlineExceeded, Internal, Unavailable, DataLoss, неизвестные
		return slog.LevelError
	}
}

// describe — причина для access-log. У *connect.Error текст Error() не
// содержит причины (WithCause), поэтому она дописывается.
func describe(err error) error {
	ce, ok := err.(*connect.Error) //nolint:errorlint // нужна сама ошибка, а не найденная в цепочке
	if !ok {
		return err
	}
	if cause := errors.Unwrap(ce); cause != nil {
		return fmt.Errorf("%s: %w", ce.Error(), cause)
	}
	return err
}
