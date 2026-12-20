package connectx_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func spanAttrs(sp sdktrace.ReadOnlySpan) map[attribute.Key]string {
	m := map[attribute.Key]string{}
	for _, kv := range sp.Attributes() {
		m[kv.Key] = kv.Value.String()
	}
	return m
}

func wantSystem(p protocol) string {
	if p == protoConnect {
		return "connectrpc"
	}
	return "grpc"
}

func TestOutcomeSuccess(t *testing.T) {
	t.Parallel()
	for _, p := range allProtocols {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary, echo)}})
			if _, err := callUnary(t.Context(), e.client(p), specUnary, "x"); err != nil {
				t.Fatal(err)
			}
			rec := e.accessLog(t)
			if rec["level"] != "INFO" || rec["code"] != nil || rec["err"] != nil {
				t.Errorf("access-log: %v", rec)
			}
			attrs := spanAttrs(e.serverSpan(t))
			want := map[attribute.Key]string{
				"rpc.system.name": wantSystem(p),
				"rpc.method":      "test.v1.TestService/Unary",
				"rpc.status_code": "OK",
			}
			for k, v := range want {
				if attrs[k] != v {
					t.Errorf("%s = %q, want %q", k, attrs[k], v)
				}
			}
			if _, ok := attrs["error.type"]; ok {
				t.Errorf("error.type у успешного вызова: %v", attrs["error.type"])
			}
		})
	}
}

func TestOutcomeError(t *testing.T) {
	t.Parallel()
	for _, p := range allProtocols {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
				func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
					return nil, connect.NewError(connect.CodeNotFound, "no such order")
				})}})
			if _, err := callUnary(t.Context(), e.client(p), specUnary, "x"); connect.CodeOf(err) != connect.CodeNotFound {
				t.Fatalf("клиент: %v", err)
			}
			rec := e.accessLog(t)
			if rec["level"] != "WARN" || rec["code"] != "NOT_FOUND" || rec["err"] != "not_found: no such order" {
				t.Errorf("access-log: %v", rec)
			}
			sp := e.serverSpan(t)
			attrs := spanAttrs(sp)
			if attrs["rpc.status_code"] != "NOT_FOUND" || attrs["error.type"] != "NOT_FOUND" {
				t.Errorf("атрибуты спана: %v", attrs)
			}
			if sp.Status().Code == codes.Error {
				t.Error("NotFound — ошибка клиента, статус спана не Error")
			}
		})
	}
}

func TestOutcomeInternalIsError(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			return nil, fmt.Errorf("db: %w", context.DeadlineExceeded)
		})}})
	_, _ = callUnary(t.Context(), e.client(protoGRPC), specUnary, "x")
	rec := e.accessLog(t)
	if rec["level"] != "ERROR" || rec["code"] != "INTERNAL" || rec["status"] != float64(200) {
		t.Errorf("access-log: %v", rec)
	}
	if rec["err"] != "internal: db: context deadline exceeded" {
		t.Errorf("err %q: нет исходной ошибки", rec["err"])
	}
	if sp := e.serverSpan(t); sp.Status().Code != codes.Error {
		t.Error("Internal по gRPC (HTTP 200): статус спана не Error")
	}
}

// TestUnimplementedIsWarn: несуществующая процедура известного сервиса —
// ошибка клиента: Warn в access-log при статусе 501, rpc.method — _OTHER.
func TestUnimplementedIsWarn(t *testing.T) {
	t.Parallel()
	unknown := connect.Spec{Procedure: "/" + testService + "/Missing", StreamType: connect.StreamTypeUnary}
	for _, p := range allProtocols {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary, echo)}})
			if _, err := callUnary(t.Context(), e.client(p), unknown, "x"); connect.CodeOf(err) != connect.CodeUnimplemented {
				t.Fatalf("клиент: %v", err)
			}
			rec := e.accessLog(t)
			if rec["level"] != "WARN" || rec["code"] != "UNIMPLEMENTED" {
				t.Errorf("access-log: %v", rec)
			}
			if p == protoConnect && rec["status"] != float64(501) {
				t.Errorf("status %v, want 501", rec["status"])
			}
			sp := e.serverSpan(t)
			attrs := spanAttrs(sp)
			if attrs["rpc.method"] != "_OTHER" || attrs["rpc.method_original"] != "test.v1.TestService/Missing" {
				t.Errorf("атрибуты спана: %v", attrs)
			}
			if sp.Name() != "POST /test.v1.TestService/" {
				t.Errorf("имя спана %q", sp.Name())
			}
		})
	}
}

// TestUnknownProceduresBoundedCardinality: сто разных неизвестных процедур
// дают один набор меток метрики и одно имя спана.
func TestUnknownProceduresBoundedCardinality(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary, echo)}})
	c := e.client(protoGRPC)
	const n = 100
	for i := range n {
		spec := connect.Spec{Procedure: fmt.Sprintf("/%s/Missing%d", testService, i), StreamType: connect.StreamTypeUnary}
		if _, err := callUnary(t.Context(), c, spec, "x"); connect.CodeOf(err) != connect.CodeUnimplemented {
			t.Fatalf("вызов %d: %v", i, err)
		}
	}
	waitFor(t, &e.spans.notifier, "сто спанов", func() bool { return len(e.spans.snapshot()) == n })
	names := map[string]bool{}
	for _, sp := range e.spans.snapshot() {
		names[sp.Name()] = true
	}
	if len(names) != 1 {
		t.Errorf("имён спанов %d: %v", len(names), names)
	}
	var rm metricdata.ResourceMetrics
	if err := e.metrics.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "http.server.request.duration" {
				continue
			}
			found = true
			h, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("тип данных %T", m.Data)
			}
			if len(h.DataPoints) != 1 {
				for _, dp := range h.DataPoints {
					t.Logf("метки: %v", dp.Attributes.ToSlice())
				}
				t.Fatalf("наборов меток %d, want 1", len(h.DataPoints))
			}
			if v, _ := h.DataPoints[0].Attributes.Value("error.type"); v.AsString() != "UNIMPLEMENTED" {
				t.Errorf("error.type %q", v.AsString())
			}
			if v, _ := h.DataPoints[0].Attributes.Value("http.route"); v.AsString() != "/test.v1.TestService/" {
				t.Errorf("http.route %q", v.AsString())
			}
		}
	}
	if !found {
		t.Fatal("нет метрики http.server.request.duration")
	}
}

// TestNotModified: 304 — успех только у Connect GET; в остальных протоколах
// клиент получает Unknown, и итог должен это показать.
func TestNotModified(t *testing.T) {
	t.Parallel()
	notModified := func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
		return nil, connecthttp.NewNotModifiedError()
	}
	t.Run("Connect GET", func(t *testing.T) {
		t.Parallel()
		e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specGet, notModified)}})
		_, err := callUnary(t.Context(), e.client(protoConnect, connecthttp.WithHTTPGet()), specGet, "x")
		if !connecthttp.IsNotModifiedError(err) {
			t.Fatalf("клиент: %v, want not modified", err)
		}
		rec := e.accessLog(t)
		if rec["status"] != float64(304) || rec["level"] != "INFO" || rec["code"] != nil {
			t.Errorf("access-log: %v", rec)
		}
	})
	t.Run("gRPC", func(t *testing.T) {
		t.Parallel()
		e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specGet, notModified)}})
		_, err := callUnary(t.Context(), e.client(protoGRPC), specGet, "x")
		if connect.CodeOf(err) != connect.CodeUnknown {
			t.Fatalf("клиент: %v, want Unknown", err)
		}
		if rec := e.accessLog(t); rec["code"] != "UNKNOWN" || rec["level"] != "ERROR" {
			t.Errorf("access-log: %v", rec)
		}
	})
}

// TestTransportErrorOutcome: ошибка gRPC, которую транспорт отдал до цепочки
// перехватчиков (таймаут, сжатие), тоже видна ядру: код из grpc-status.
func TestTransportErrorOutcome(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, header, value, code, level string
	}{
		{"истёкший таймаут", "Grpc-Timeout", "1n", "DEADLINE_EXCEEDED", "ERROR"},
		{"неверный таймаут", "Grpc-Timeout", "abc", "INVALID_ARGUMENT", "WARN"},
		{"неизвестное сжатие", "Grpc-Encoding", "foo", "UNIMPLEMENTED", "WARN"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary, echo)}})
			// Пустое сообщение gRPC: флаг сжатия 0, длина 0.
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.base+procUnary, bytes.NewReader(make([]byte, 5)))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/grpc")
			req.Header.Set("Te", "trailers")
			req.Header.Set(tt.header, tt.value)
			resp, err := h2cClient().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.Header.Get("Grpc-Status") == "" && resp.Trailer.Get("Grpc-Status") == "" {
				t.Fatal("нет grpc-status")
			}
			rec := e.accessLog(t)
			if rec["code"] != tt.code || rec["level"] != tt.level {
				t.Errorf("access-log: %v, want code %s level %s", rec, tt.code, tt.level)
			}
			if attrs := spanAttrs(e.serverSpan(t)); attrs["rpc.status_code"] != tt.code || attrs["rpc.system.name"] != "grpc" {
				t.Errorf("атрибуты спана: %v", attrs)
			}
		})
	}
}
