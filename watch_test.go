package connectx_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/a1exv1/go-platform-core/health"

	connectx "github.com/a1exv1/go-platform-connect"
)

// Процедуры grpc.health.v1. Тесты ниже закрепляют устройство grpchealth
// v2.1.0, на которое опирается адаптер: Watch вызывает Check внутри вызова с
// процедурой watchProcedure. Если grpchealth сменит путь или перестанет
// звать Check, TestWatchSharedPoll увидит лишние прогоны проверок.
const (
	checkProcedure = "/grpc.health.v1.Health/Check"
	watchProcedure = "/grpc.health.v1.Health/Watch"
	pollInterval   = time.Second
)

// healthStream — ServerStream для прямого вызова connect.Server.Call без
// сети: запрос с полем service, ответы — имена статусов.
type healthStream struct {
	service  string
	received bool
	sent     chan string
}

func newHealthStream(service string) *healthStream {
	return &healthStream{service: service, sent: make(chan string, 64)}
}

func (s *healthStream) Receive(msg any) error {
	if s.received {
		return errors.New("second receive")
	}
	s.received = true
	m := msg.(proto.Message).ProtoReflect()
	m.Set(m.Descriptor().Fields().ByName("service"), protoreflect.ValueOfString(s.service))
	return nil
}

func (s *healthStream) SendHeaders() error { return nil }

func (s *healthStream) Send(msg any) error {
	m := msg.(proto.Message).ProtoReflect()
	fd := m.Descriptor().Fields().ByName("status")
	s.sent <- string(fd.Enum().Values().ByNumber(m.Get(fd).Enum()).Name())
	return nil
}

// last возвращает последний отправленный статус или "" без новых.
func (s *healthStream) drain() []string {
	var out []string
	for {
		select {
		case v := <-s.sent:
			out = append(out, v)
		default:
			return out
		}
	}
}

// fixture — health с одной readiness-проверкой и счётчиком прогонов.
type fixture struct {
	h     *health.Health
	cs    *connect.Server
	runs  atomic.Int64
	fail  atomic.Bool
	watch sync.WaitGroup
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{h: health.New(health.WithLogger(slog.New(slog.DiscardHandler)))}
	f.h.AddReadiness(health.CheckFunc("dep", func(context.Context) error {
		f.runs.Add(1)
		if f.fail.Load() {
			return errors.New("dep down")
		}
		return nil
	}))
	f.cs = connectx.NewServer()
	connectx.RegisterHealth(f.cs, f.h, connectx.WithHealthPollInterval(pollInterval))
	return f
}

// subscribe открывает Watch; cancel завершает подписку.
func (f *fixture) subscribe(t *testing.T, service string) (*healthStream, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	s := newHealthStream(service)
	f.watch.Go(func() {
		// CallInfo со Spec — как у транспорта connecthttp перед Server.Call.
		info := &connect.CallInfo{Spec: connect.Spec{Procedure: watchProcedure, StreamType: connect.StreamTypeServer}}
		if err := f.cs.Call(ctx, watchProcedure, info, s); err != nil {
			t.Errorf("Watch: %v", err)
		}
	})
	return s, cancel
}

func (f *fixture) check(t *testing.T, service string) (string, error) {
	t.Helper()
	s := newHealthStream(service)
	info := &connect.CallInfo{Spec: connect.Spec{Procedure: checkProcedure, StreamType: connect.StreamTypeUnary}}
	if err := f.cs.Call(t.Context(), checkProcedure, info, s); err != nil {
		return "", err
	}
	return <-s.sent, nil
}

func wantSent(t *testing.T, s *healthStream, want ...string) {
	t.Helper()
	got := s.drain()
	if len(got) != len(want) {
		t.Fatalf("отправлено %v, want %v", got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("отправлено %v, want %v", got, want)
		}
	}
}

func TestWatchFirstResponseAndChange(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.h.MarkStarted()
		s, cancel := f.subscribe(t, "")
		synctest.Wait()
		wantSent(t, s, "SERVING") // сразу, без ожидания интервала

		f.fail.Store(true)
		time.Sleep(pollInterval) // часы synctest: следующий тик опроса
		synctest.Wait()
		wantSent(t, s, "NOT_SERVING")

		time.Sleep(pollInterval) // без смены — ничего не отправляется
		synctest.Wait()
		wantSent(t, s)

		cancel()
		f.watch.Wait()
	})
}

// TestWatchSharedPoll: N подписчиков — один прогон проверки за тик.
func TestWatchSharedPoll(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.h.MarkStarted()
		const n = 10
		var cancels []context.CancelFunc
		var streams []*healthStream
		for range n {
			s, cancel := f.subscribe(t, "")
			streams = append(streams, s)
			cancels = append(cancels, cancel)
		}
		synctest.Wait()
		for _, s := range streams {
			wantSent(t, s, "SERVING")
		}
		if got := f.runs.Load(); got != 1 {
			t.Fatalf("прогонов после подписки %d, want 1", got)
		}
		for i := 2; i <= 4; i++ {
			time.Sleep(pollInterval)
			synctest.Wait()
			if got := f.runs.Load(); got != int64(i) {
				t.Fatalf("прогонов после тика %d: %d, want %d", i-1, got, i)
			}
		}
		for _, c := range cancels {
			c()
		}
		f.watch.Wait()
	})
}

// TestWatchShuttingDownImmediate: NOT_SERVING сразу после MarkShuttingDown,
// без ожидания интервала и без прогона проверок; опрос прекращается.
func TestWatchShuttingDownImmediate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.h.MarkStarted()
		a, cancelA := f.subscribe(t, "")
		b, cancelB := f.subscribe(t, "test.v1.Unknown")
		synctest.Wait()
		wantSent(t, a, "SERVING")
		wantSent(t, b, "SERVICE_UNKNOWN")
		runs := f.runs.Load()
		start := time.Now()

		f.h.MarkShuttingDown()
		synctest.Wait()
		if !time.Now().Equal(start) {
			t.Fatal("NOT_SERVING пришёл по тику опроса, а не сразу")
		}
		wantSent(t, a, "NOT_SERVING")
		wantSent(t, b) // неизвестный сервис остаётся неизвестным

		for range 5 {
			time.Sleep(pollInterval)
		}
		synctest.Wait()
		if got := f.runs.Load(); got != runs {
			t.Errorf("после MarkShuttingDown прогонов %d, want %d: опрос не остановлен", got, runs)
		}
		cancelA()
		cancelB()
		f.watch.Wait()
	})
}

// TestWatchPollStopsWithLastSubscriber: горутина опроса останавливается с
// последним подписчиком; новый подписчик получает свежий результат, а не
// устаревший кэш.
func TestWatchPollStopsWithLastSubscriber(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.h.MarkStarted()
		a, cancelA := f.subscribe(t, "")
		synctest.Wait()
		wantSent(t, a, "SERVING")
		cancelA()
		f.watch.Wait()

		runs := f.runs.Load()
		for range 5 {
			time.Sleep(pollInterval)
		}
		synctest.Wait()
		if got := f.runs.Load(); got != runs {
			t.Fatalf("без подписчиков прогонов %d, want %d: опрос не остановлен", got, runs)
		}

		f.fail.Store(true)
		b, cancelB := f.subscribe(t, "")
		synctest.Wait()
		wantSent(t, b, "NOT_SERVING") // свежий прогон, не кэш SERVING
		cancelB()
		f.watch.Wait()
	})
}

// TestWatchSubscribeUnsubscribeRace: последний подписчик уходит, новый
// приходит одновременно — опрос не течёт и не двоится.
func TestWatchSubscribeUnsubscribeRace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.h.MarkStarted()
		for range 50 {
			_, cancelOld := f.subscribe(t, "")
			synctest.Wait()
			s, cancelNew := f.subscribe(t, "")
			cancelOld()
			synctest.Wait()
			wantSent(t, s, "SERVING")
			cancelNew()
		}
		f.watch.Wait()
		synctest.Wait()
		runs := f.runs.Load()
		for range 5 {
			time.Sleep(pollInterval)
		}
		synctest.Wait()
		if got := f.runs.Load(); got != runs {
			t.Fatalf("без подписчиков прогонов %d, want %d: горутина опроса осталась", got, runs)
		}
	})
}

// TestWatchUnknownServiceNoPoll: подписка на неизвестный сервис не держит
// опрос readiness: её статус SERVICE_UNKNOWN от проверок не зависит.
func TestWatchUnknownServiceNoPoll(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.h.MarkStarted()
		s, cancel := f.subscribe(t, "test.v1.Unknown")
		synctest.Wait()
		wantSent(t, s, "SERVICE_UNKNOWN")
		for range 5 {
			time.Sleep(pollInterval)
		}
		synctest.Wait()
		if got := f.runs.Load(); got != 0 {
			t.Errorf("прогонов %d, want 0", got)
		}
		cancel()
		f.watch.Wait()
	})
}

func TestCheck(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.cs.Register(unaryMethod(specUnary, echo))
	for _, svc := range []string{"", testService, "grpc.health.v1.Health"} {
		if got, err := f.check(t, svc); err != nil || got != "NOT_SERVING" {
			t.Errorf("до MarkStarted Check(%q) = %q, %v; want NOT_SERVING", svc, got, err)
		}
	}
	f.h.MarkStarted()
	runs := f.runs.Load()
	for _, svc := range []string{"", testService} {
		if got, err := f.check(t, svc); err != nil || got != "SERVING" {
			t.Errorf("Check(%q) = %q, %v; want SERVING", svc, got, err)
		}
	}
	if got := f.runs.Load() - runs; got != 2 {
		t.Errorf("унарный Check: прогонов %d, want 2 (каждый вызов — свежий Ready)", got)
	}
	if _, err := f.check(t, "test.v1.Unknown"); connect.CodeOf(err) != connect.CodeNotFound {
		t.Errorf("неизвестный сервис: %v, want NotFound", err)
	}
	f.h.MarkShuttingDown()
	if got, err := f.check(t, ""); err != nil || got != "NOT_SERVING" {
		t.Errorf("после MarkShuttingDown Check = %q, %v; want NOT_SERVING", got, err)
	}
}

func TestRegisterHealthPanics(t *testing.T) {
	t.Parallel()
	for name, fn := range map[string]func(){
		"interval 0":  func() { connectx.WithHealthPollInterval(0) },
		"interval <0": func() { connectx.WithHealthPollInterval(-time.Second) },
		"nil cs":      func() { connectx.RegisterHealth(nil, health.New()) },
		"nil health":  func() { connectx.RegisterHealth(connectx.NewServer(), nil) },
	} {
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
