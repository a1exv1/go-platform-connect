package connectx_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	httpserver "github.com/a1exv1/go-platform-httpserver"

	connectx "github.com/a1exv1/go-platform-connect"
)

// remoteErr — ошибка исходящего вызова к соседнему сервису.
func remoteErr() error {
	return connect.NewError(connect.CodeNotFound, "billing: account 42 missing in shard-7").WithRemote()
}

var errDomain = errors.New("orders: order not found")

func TestErrorTranslation(t *testing.T) {
	t.Parallel()
	detail, err := connectproto.NewErrorDetail(wrapperspb.String("detail"))
	if err != nil {
		t.Fatal(err)
	}
	mapper := func(_ context.Context, err error) *connect.Error {
		switch {
		case errors.Is(err, errDomain):
			return connect.NewError(connect.CodeNotFound, "order not found")
		case strings.Contains(err.Error(), "explicit-internal"):
			return connect.NewError(connect.CodeInternal, "storage is read-only")
		case strings.Contains(err.Error(), "mapper-remote"):
			return connect.NewError(connect.CodeAborted, "leak").WithRemote()
		case strings.Contains(err.Error(), "own-cause"):
			return connect.NewError(connect.CodeUnavailable, "try later").WithCause(errors.New("mapper cause"))
		case strings.Contains(err.Error(), "mapper-panic"):
			panic("mapper exploded")
		}
		return nil
	}
	tests := []struct {
		name     string
		handler  unaryFunc
		wantCode connect.Code
		wantMsg  string
		detail   bool
		// logErr — подстрока исходной ошибки в err access-log.
		logErr string
	}{
		{
			name: "локальная ошибка уходит с сообщением и деталями",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, connect.NewError(connect.CodeInvalidArgument, "bad name").WithDetail(detail)
			},
			wantCode: connect.CodeInvalidArgument, wantMsg: "bad name", detail: true,
		},
		{
			name: "обёрнутая локальная ошибка уходит как есть",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, fmt.Errorf("orders: %w", connect.NewError(connect.CodeAlreadyExists, "duplicate"))
			},
			wantCode: connect.CodeAlreadyExists, wantMsg: "duplicate",
		},
		{
			name: "удалённая ошибка — Internal без сообщения",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, remoteErr()
			},
			wantCode: connect.CodeInternal, logErr: "shard-7",
		},
		{
			name: "обёрнутая удалённая ошибка — Internal без сообщения",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, fmt.Errorf("billing: %w", remoteErr())
			},
			wantCode: connect.CodeInternal,
		},
		{
			name: "DeadlineExceeded исходящего вызова при живом ctx — Internal",
			handler: func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				out, cancel := context.WithTimeout(ctx, time.Nanosecond)
				defer cancel()
				<-out.Done()
				return nil, fmt.Errorf("billing call: %w", out.Err())
			},
			wantCode: connect.CodeInternal,
		},
		{
			name: "удалённый DeadlineExceeded при живом ctx — Internal",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, connect.NewError(connect.CodeDeadlineExceeded, "").WithRemote()
			},
			wantCode: connect.CodeInternal,
		},
		{
			name: "доменная ошибка — маппер",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, fmt.Errorf("repo: %w", errDomain)
			},
			wantCode: connect.CodeNotFound, wantMsg: "order not found", logErr: "repo: orders: order not found",
		},
		{
			name: "маппер со своей причиной — исходная ошибка тоже в access-log",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, errors.New("own-cause: db timeout")
			},
			wantCode: connect.CodeUnavailable, wantMsg: "try later", logErr: "own-cause: db timeout",
		},
		{
			name: "маппер вернул Internal с сообщением — сообщение уходит",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, errors.New("explicit-internal")
			},
			wantCode: connect.CodeInternal, wantMsg: "storage is read-only",
		},
		{
			name: "маппер вернул удалённую ошибку — Internal без сообщения",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, errors.New("mapper-remote")
			},
			wantCode: connect.CodeInternal,
		},
		{
			name: "паника маппера — Internal без сообщения",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, errors.New("mapper-panic: secret dsn")
			},
			wantCode: connect.CodeInternal,
		},
		{
			name: "неизвестная ошибка — Internal без сообщения",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				return nil, errors.New("pq: password authentication failed for user admin")
			},
			wantCode: connect.CodeInternal,
		},
		{
			name: "паника обработчика — Internal без сообщения",
			handler: func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
				panic("secret token abc")
			},
			wantCode: connect.CodeInternal,
		},
	}
	for _, tt := range tests {
		for _, p := range allProtocols {
			t.Run(tt.name+"/"+string(p), func(t *testing.T) {
				t.Parallel()
				e := startEnv(t, envConfig{
					serverOpts: []connectx.Option{connectx.WithErrorMapper(mapper)},
					methods:    []connect.Method{unaryMethod(specUnary, tt.handler)},
				})
				_, err := callUnary(t.Context(), e.client(p), specUnary, "x")
				if got := connect.CodeOf(err); got != tt.wantCode {
					t.Fatalf("код %v, want %v (err %v)", got, tt.wantCode, err)
				}
				var ce *connect.Error
				if !errors.As(err, &ce) {
					t.Fatalf("ошибка не *connect.Error: %v", err)
				}
				if ce.Message() != tt.wantMsg {
					t.Errorf("сообщение %q, want %q", ce.Message(), tt.wantMsg)
				}
				if got := len(ce.Details()); tt.detail && got != 1 || !tt.detail && got != 0 {
					t.Errorf("деталей %d", got)
				}
				for _, secret := range []string{"shard-7", "secret", "password", "mapper exploded", "billing"} {
					if strings.Contains(err.Error(), secret) {
						t.Errorf("клиенту ушло внутреннее %q: %v", secret, err)
					}
				}
				// Итог в access-log совпадает с ответом: адаптер переводит сам, а
				// не полагается на connect-go (удалённая ошибка — INTERNAL, а не
				// код соседа).
				rec := e.accessLog(t)
				if want := strings.ToUpper(tt.wantCode.String()); rec["code"] != want {
					t.Errorf("code в access-log %v, want %s", rec["code"], want)
				}
				if tt.logErr != "" && !strings.Contains(fmt.Sprint(rec["err"]), tt.logErr) {
					t.Errorf("err в access-log %q: нет исходной ошибки %q", rec["err"], tt.logErr)
				}
			})
		}
	}
}

// TestRequestDeadlineExceeded: истёк ctx самого запроса (таймаут из
// заголовка клиента) — клиент получает DeadlineExceeded, а не Internal, даже
// если обработчик вернул удалённую ошибку исходящего вызова. Запрос — сырой
// Connect без дедлайна у клиента: иначе клиент рвёт поток раньше, чем истекает
// ctx на сервере.
func TestRequestDeadlineExceeded(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%v", remote), func(t *testing.T) {
			t.Parallel()
			gotCtxErr := make(chan error, 1)
			e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
				func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
					<-ctx.Done()
					gotCtxErr <- ctx.Err()
					if remote {
						return nil, fmt.Errorf("billing: %w", connect.NewError(connect.CodeDeadlineExceeded, "shard-7").WithRemote())
					}
					return nil, fmt.Errorf("billing: %w", ctx.Err())
				})}})
			body, err := proto.Marshal(wrapperspb.String("x"))
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, e.base+procUnary, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/proto")
			req.Header.Set("Connect-Protocol-Version", "1")
			req.Header.Set("Connect-Timeout-Ms", "50")
			resp, err := h1Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusGatewayTimeout || !strings.Contains(string(raw), `"deadline_exceeded"`) {
				t.Fatalf("ответ %d %s, want 504 deadline_exceeded", resp.StatusCode, raw)
			}
			if strings.Contains(string(raw), "shard-7") || strings.Contains(string(raw), "billing") {
				t.Errorf("клиенту ушло внутреннее: %s", raw)
			}
			if err := <-gotCtxErr; !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("ctx обработчика: %v", err)
			}
			if rec := e.accessLog(t); rec["code"] != "DEADLINE_EXCEEDED" || rec["level"] != "ERROR" {
				t.Errorf("access-log: %v", rec)
			}
		})
	}
}

// TestClientCancel: клиент отменил вызов — итог Canceled (Warn).
func TestClientCancel(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
		func(ctx context.Context, _ *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		})}})
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-entered
		cancel()
	}()
	if _, err := callUnary(ctx, e.client(protoGRPC), specUnary, "x"); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("клиент: %v", err)
	}
	rec := e.accessLog(t)
	if rec["code"] != "CANCELLED" { // gRPC: имя кода по grpc/statuscodes
		t.Errorf("code %v", rec["code"])
	}
	if rec["level"] != "WARN" {
		t.Errorf("level %v, want WARN", rec["level"])
	}
}

func TestPanicLogged(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			panic("boom-value")
		})}})
	if _, err := callUnary(t.Context(), e.client(protoConnect), specUnary, "x"); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("клиент: %v", err)
	}
	recs := e.logs.records(t, "connect handler panic")
	if len(recs) != 1 {
		t.Fatalf("записей о панике %d:\n%s", len(recs), e.logs)
	}
	rec := recs[0]
	if rec["level"] != "ERROR" || rec["procedure"] != procUnary || rec["panic"] != "boom-value" {
		t.Errorf("запись о панике: %v", rec)
	}
	if stack, _ := rec["stack"].(string); !strings.Contains(stack, "errors_test.go") {
		t.Errorf("в стеке нет места паники: %q", stack)
	}
	acc := e.accessLog(t)
	if errText, _ := acc["err"].(string); !strings.Contains(errText, "boom-value") {
		t.Errorf("err в access-log %q: значение паники не записано", errText)
	}
}

func TestMapperPanicLogged(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{
		serverOpts: []connectx.Option{connectx.WithErrorMapper(func(context.Context, error) *connect.Error { panic("mapper-boom") })},
		methods: []connect.Method{unaryMethod(specUnary, func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			return nil, errDomain
		})},
	})
	if _, err := callUnary(t.Context(), e.client(protoConnect), specUnary, "x"); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("клиент: %v", err)
	}
	recs := e.logs.records(t, "connect error mapper panic")
	if len(recs) != 1 || recs[0]["level"] != "ERROR" || recs[0]["panic"] != "mapper-boom" {
		t.Fatalf("запись о панике маппера: %v\n%s", recs, e.logs)
	}
	if acc := e.accessLog(t); !strings.Contains(fmt.Sprint(acc["err"]), errDomain.Error()) {
		t.Errorf("err в access-log %v: нет исходной ошибки", acc["err"])
	}
}

// TestAbortHandlerPropagates: http.ErrAbortHandler не превращается в ответ
// Internal и не пишется как паника адаптера: ядро обрывает поток.
func TestAbortHandlerPropagates(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
		func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
			panic(http.ErrAbortHandler)
		})}})
	_, err := callUnary(t.Context(), e.client(protoGRPC), specUnary, "x")
	if err == nil {
		t.Fatal("вызов успешен, ожидался обрыв")
	}
	// Ошибку создаёт клиент по сбросу потока (RST_STREAM); ответа с кодом
	// сервер не отправлял.
	if strings.Contains(err.Error(), "abort") || strings.Contains(err.Error(), "panic") {
		t.Errorf("клиенту ушли подробности: %v", err)
	}
	e.accessLog(t) // запрос завершён
	if recs := e.logs.records(t, "connect handler panic"); len(recs) != 0 {
		t.Errorf("ErrAbortHandler записан как паника: %v", recs)
	}
}

// TestInterceptorOrder: перехватчики сервиса идут внутри платформенных, в
// порядке передачи; их паника и ошибки проходят перевод.
func TestInterceptorOrder(t *testing.T) {
	t.Parallel()
	var (
		mu    sync.Mutex
		order []string
	)
	mk := func(name string) connect.ServerInterceptor {
		return func(next connect.ServerFunc) connect.ServerFunc {
			return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				return next(ctx, spec, stream)
			}
		}
	}
	auth := func(connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			if _, ok := connect.CallInfoForServerContext(ctx); !ok {
				return errors.New("no call info")
			}
			return connect.NewError(connect.CodeUnauthenticated, "")
		}
	}
	e := startEnv(t, envConfig{
		serverOpts: []connectx.Option{connectx.WithInterceptors(mk("a"), mk("b")), connectx.WithInterceptors(auth)},
		methods:    []connect.Method{unaryMethod(specUnary, echo)},
	})
	_, err := callUnary(t.Context(), e.client(protoConnect), specUnary, "x")
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("клиент: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(order, ",") != "a,b" {
		t.Errorf("порядок %v, want a,b", order)
	}
	if rec := e.accessLog(t); rec["code"] != "UNAUTHENTICATED" || rec["status"] != float64(401) {
		t.Errorf("access-log: %v", rec)
	}
}

func TestOptionPanics(t *testing.T) {
	t.Parallel()
	tests := map[string]func(){
		"nil mapper":      func() { connectx.WithErrorMapper(nil) },
		"nil interceptor": func() { connectx.WithInterceptors(nil) },
	}
	for name, fn := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if recover() == nil {
					t.Error("нет паники")
				}
			}()
			fn()
		})
	}
}

// TestTransportErrorTextStripped: локальные *connect.Error, которые создаёт
// сам connect-go из ошибок потока (marshal, чтение тела), уходят клиенту
// кодом без сообщения: в нём бывает внутреннее (адрес пода, текст кодека).
func TestTransportErrorTextStripped(t *testing.T) {
	t.Parallel()
	t.Run("marshal", func(t *testing.T) {
		t.Parallel()
		for _, p := range allProtocols {
			t.Run(string(p), func(t *testing.T) {
				t.Parallel()
				e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary,
					func(context.Context, *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
						return wrapperspb.String("bad \xff utf8"), nil
					})}})
				_, err := callUnary(t.Context(), e.client(p), specUnary, "x")
				var ce *connect.Error
				if !errors.As(err, &ce) || ce.Code() != connect.CodeInternal || ce.Message() != "" {
					t.Fatalf("клиент: %v, want Internal без сообщения", err)
				}
				if rec := e.accessLog(t); !strings.Contains(fmt.Sprint(rec["err"]), "marshal") {
					t.Errorf("err в access-log %v: нет текста транспорта", rec["err"])
				}
			})
		}
	})
	t.Run("медленное тело", func(t *testing.T) {
		t.Parallel()
		e := startEnv(t, envConfig{
			cfg:     httpserver.Config{ReadTimeout: 300 * time.Millisecond},
			methods: []connect.Method{unaryMethod(specUnary, echo)},
		})
		conn, err := net.Dial("tcp", e.srv.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		// Тело короче Content-Length: сервер упирается в ReadTimeout.
		_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/proto\r\nContent-Length: 10\r\n\r\n\x0a\x01", procUnary)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(conn)
		resp := string(raw)
		if strings.Contains(resp, "i/o timeout") || strings.Contains(resp, "127.0.0.1") {
			t.Fatalf("клиенту ушёл текст транспорта:\n%s", resp)
		}
		if !strings.Contains(resp, `"deadline_exceeded"`) {
			t.Fatalf("ответ без кода deadline_exceeded:\n%s", resp)
		}
	})
	t.Run("ошибка данных клиента сохраняет сообщение", func(t *testing.T) {
		t.Parallel()
		e := startEnv(t, envConfig{methods: []connect.Method{unaryMethod(specUnary, echo)}})
		_, err := callUnary(t.Context(), e.client(protoGRPC), specUnary, strings.Repeat("x", 4<<20+1))
		var ce *connect.Error
		if !errors.As(err, &ce) || ce.Code() != connect.CodeResourceExhausted || ce.Message() == "" {
			t.Fatalf("клиент: %v, want ResourceExhausted с сообщением о размере", err)
		}
	})
}
