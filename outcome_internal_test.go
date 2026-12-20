package connectx

import (
	"log/slog"
	"testing"

	"connectrpc.com/connect/v2"
)

// TestCodeTable закрепляет перевод каждого кода: имя для rpc.status_code и
// error.type (semconv v1.45), HTTP-эквивалент (протокол Connect) и уровень
// access-log.
func TestCodeTable(t *testing.T) {
	t.Parallel()
	tests := []struct {
		code     connect.Code
		connect  string
		grpc     string
		status   int
		level    slog.Level
		hasLevel bool
	}{
		{0, "OK", "OK", 200, 0, false},
		{connect.CodeCanceled, "CANCELED", "CANCELLED", 499, slog.LevelWarn, true},
		{connect.CodeUnknown, "UNKNOWN", "UNKNOWN", 500, slog.LevelError, true},
		{connect.CodeInvalidArgument, "INVALID_ARGUMENT", "INVALID_ARGUMENT", 400, slog.LevelWarn, true},
		{connect.CodeDeadlineExceeded, "DEADLINE_EXCEEDED", "DEADLINE_EXCEEDED", 504, slog.LevelError, true},
		{connect.CodeNotFound, "NOT_FOUND", "NOT_FOUND", 404, slog.LevelWarn, true},
		{connect.CodeAlreadyExists, "ALREADY_EXISTS", "ALREADY_EXISTS", 409, slog.LevelWarn, true},
		{connect.CodePermissionDenied, "PERMISSION_DENIED", "PERMISSION_DENIED", 403, slog.LevelWarn, true},
		{connect.CodeResourceExhausted, "RESOURCE_EXHAUSTED", "RESOURCE_EXHAUSTED", 429, slog.LevelWarn, true},
		{connect.CodeFailedPrecondition, "FAILED_PRECONDITION", "FAILED_PRECONDITION", 400, slog.LevelWarn, true},
		{connect.CodeAborted, "ABORTED", "ABORTED", 409, slog.LevelWarn, true},
		{connect.CodeOutOfRange, "OUT_OF_RANGE", "OUT_OF_RANGE", 400, slog.LevelWarn, true},
		{connect.CodeUnimplemented, "UNIMPLEMENTED", "UNIMPLEMENTED", 501, slog.LevelWarn, true},
		{connect.CodeInternal, "INTERNAL", "INTERNAL", 500, slog.LevelError, true},
		{connect.CodeUnavailable, "UNAVAILABLE", "UNAVAILABLE", 503, slog.LevelError, true},
		{connect.CodeDataLoss, "DATA_LOSS", "DATA_LOSS", 500, slog.LevelError, true},
		{connect.CodeUnauthenticated, "UNAUTHENTICATED", "UNAUTHENTICATED", 401, slog.LevelWarn, true},
		{connect.Code(99), "CODE_99", "CODE_99", 500, slog.LevelError, true},
	}
	for _, tt := range tests {
		if got := statusCodeName(tt.code, systemConnect); got != tt.connect {
			t.Errorf("statusCodeName(%d, connectrpc) = %q, want %q", tt.code, got, tt.connect)
		}
		if got := statusCodeName(tt.code, systemGRPC); got != tt.grpc {
			t.Errorf("statusCodeName(%d, grpc) = %q, want %q", tt.code, got, tt.grpc)
		}
		if got := httpStatus(tt.code); got != tt.status {
			t.Errorf("httpStatus(%d) = %d, want %d", tt.code, got, tt.status)
		}
		lv := codeLevel(tt.code)
		if (lv != nil) != tt.hasLevel || lv != nil && lv.Level() != tt.level {
			t.Errorf("codeLevel(%d) = %v, want %v (set %v)", tt.code, lv, tt.level, tt.hasLevel)
		}
	}
}

func TestRPCSystem(t *testing.T) {
	t.Parallel()
	for proto, want := range map[string]string{"connect": systemConnect, "grpc": systemGRPC, "grpcweb": systemGRPC, "": systemConnect} {
		if got := rpcSystem(proto); got != want {
			t.Errorf("rpcSystem(%q) = %q, want %q", proto, got, want)
		}
	}
}
