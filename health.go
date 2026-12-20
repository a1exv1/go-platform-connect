package connectx

import (
	"context"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/grpchealth/v2"

	"github.com/a1exv1/go-platform-core/health"
)

// defaultHealthPollInterval — интервал общего опроса для Watch по умолчанию.
const defaultHealthPollInterval = 5 * time.Second

// watchProcedure — путь Watch в grpchealth v2.1.0: Check, вызванный внутри
// него, отвечает из общего опроса. Закреплено тестами.
const watchProcedure = "/" + grpchealth.HealthV1ServiceName + "/Watch"

// HealthOption настраивает RegisterHealth.
type HealthOption func(*healthOptions)

type healthOptions struct {
	pollInterval time.Duration
}

// WithHealthPollInterval задаёт интервал общего опроса readiness для
// подписчиков Watch (по умолчанию 5s). Опрос гоняет readiness-проверки
// зависимостей, но только пока есть хотя бы один подписчик Watch: один прогон
// за интервал на RegisterHealth, сколько бы ни было подписчиков.
// Неположительный интервал — паника.
func WithHealthPollInterval(d time.Duration) HealthOption {
	if d <= 0 {
		panic("connectx: WithHealthPollInterval: interval must be positive")
	}
	return func(o *healthOptions) { o.pollInterval = d }
}

// RegisterHealth регистрирует на cs сервис grpc.health.v1 (Check и Watch)
// поверх h.
//
// Check: пустой сервис и сервисы, зарегистрированные на cs, — SERVING, если
// h.Ready(ctx).OK, иначе NOT_SERVING (в том числе до MarkStarted и после
// MarkShuttingDown); прочие — NotFound. Каждый унарный Check — свежий прогон
// readiness-проверок.
//
// Watch (клиенты grpc-go с health-checking на стороне клиента): подписчик
// сразу получает текущий статус, затем — только смену. Статус берётся из
// общего опроса h.Ready с интервалом WithHealthPollInterval: первый
// подписчик получает свежий прогон, пришедший позже — последний результат
// (устаревание не больше интервала опроса). Опрос запускается с первым
// подписчиком и останавливается с последним. MarkShuttingDown даёт
// NOT_SERVING всем подписчикам сразу, без ожидания интервала, и прекращает
// опрос. Стрим Watch завершается в начале остановки сервера (Mount).
//
// RegisterHealth вызывается до Mount: процедуры, зарегистрированные после
// Mount, не смонтированы, и сервер ответит на них 404. nil cs или h — паника.
func RegisterHealth(cs *connect.Server, h *health.Health, opts ...HealthOption) {
	if cs == nil || h == nil {
		panic("connectx: RegisterHealth: nil server or health")
	}
	o := healthOptions{pollInterval: defaultHealthPollInterval}
	for _, opt := range opts {
		opt(&o)
	}
	grpchealth.Register(cs, &healthChecker{
		h:        h,
		interval: o.pollInterval,
		reg:      &registry{server: cs},
		subs:     map[uint64]func(){},
	})
}

// healthChecker реализует grpchealth.Checker и grpchealth.Watcher.
type healthChecker struct {
	h        *health.Health
	interval time.Duration
	reg      *registry

	mu      sync.Mutex
	nextID  uint64
	subs    map[uint64]func() // onChange подписчиков Watch
	poll    *pollRun          // текущий опрос; nil — подписчиков нет
	last    grpchealth.Status // результат опроса, если lastSet
	lastSet bool
}

// pollRun — один запуск горутины опроса.
type pollRun struct {
	cancel context.CancelFunc
	first  chan struct{} // закрывается, когда опубликован первый результат
	done   chan struct{} // закрывается, когда горутина вышла
}

var _ grpchealth.Watcher = (*healthChecker)(nil)

// Check реализует grpchealth.Checker.
func (c *healthChecker) Check(ctx context.Context, req *grpchealth.CheckRequest) (*grpchealth.CheckResponse, error) {
	if !c.knownService(req.Service) {
		return nil, connect.Errorf(connect.CodeNotFound, "unknown service %q", req.Service)
	}
	if info, ok := connect.CallInfoForServerContext(ctx); ok && info.Spec.Procedure == watchProcedure {
		return &grpchealth.CheckResponse{Status: c.polled(ctx)}, nil
	}
	return &grpchealth.CheckResponse{Status: c.ready(ctx)}, nil
}

// knownService: пустое имя (весь процесс) или сервис с процедурами на cs.
func (c *healthChecker) knownService(service string) bool {
	if service == "" {
		return true
	}
	return c.reg.hasService(service)
}

// ready — свежий статус: прогон readiness-проверок. После MarkShuttingDown
// проверки не запускаются.
func (c *healthChecker) ready(ctx context.Context) grpchealth.Status {
	select {
	case <-c.h.ShuttingDown():
		return grpchealth.StatusNotServing
	default:
	}
	if c.h.Ready(ctx).OK {
		return grpchealth.StatusServing
	}
	return grpchealth.StatusNotServing
}

// polled — статус из общего опроса. Если опрос ещё не дал первого
// результата, ждёт его; без опроса (подписка уже снята) — свежий прогон.
func (c *healthChecker) polled(ctx context.Context) grpchealth.Status {
	c.mu.Lock()
	run, st, ok := c.poll, c.last, c.lastSet
	c.mu.Unlock()
	if ok {
		return st
	}
	if run != nil {
		select {
		case <-run.first:
		case <-run.done:
		case <-ctx.Done():
		}
		c.mu.Lock()
		st, ok = c.last, c.lastSet && c.poll == run
		c.mu.Unlock()
		if ok {
			return st
		}
	}
	if ctx.Err() != nil {
		// Подписчик ушёл: ответ никто не прочтёт, прогон проверок не нужен.
		return grpchealth.StatusNotServing
	}
	return c.ready(ctx)
}

// Watch реализует grpchealth.Watcher: подписывает onChange на общий опрос.
// Первый подписчик запускает опрос, stop последнего останавливает его и ждёт
// выхода горутины.
func (c *healthChecker) Watch(_ context.Context, req *grpchealth.CheckRequest, onChange func()) (func(), error) {
	if !c.knownService(req.Service) {
		// SERVICE_UNKNOWN от проверок не зависит: опрос не нужен.
		return func() {}, nil
	}
	c.mu.Lock()
	id := c.nextID
	c.nextID++
	c.subs[id] = onChange
	if c.poll == nil {
		c.poll = c.startPoll() //nolint:contextcheck // опрос живёт дольше вызова Watch, см. startPoll
		c.lastSet = false      // новый первый подписчик получает свежий прогон
	}
	c.mu.Unlock()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			c.mu.Lock()
			delete(c.subs, id)
			var run *pollRun
			if len(c.subs) == 0 && c.poll != nil {
				run = c.poll
				c.poll = nil
				c.lastSet = false
				run.cancel()
			}
			c.mu.Unlock()
			if run != nil {
				<-run.done
			}
		})
	}
	return stop, nil
}

// startPoll запускает горутину опроса. Её ctx не наследует ctx вызова Watch:
// по контракту grpchealth.Watcher тот действует только на время вызова, а
// опрос живёт, пока есть подписчики. Вызывается под c.mu.
func (c *healthChecker) startPoll() *pollRun {
	ctx, cancel := context.WithCancel(context.Background())
	run := &pollRun{cancel: cancel, first: make(chan struct{}), done: make(chan struct{})}
	go c.run(ctx, run)
	return run
}

// run — горутина опроса: публикует статус сразу, затем на каждом тике и
// сразу по MarkShuttingDown; после MarkShuttingDown выходит — статус больше
// не изменится.
func (c *healthChecker) run(ctx context.Context, run *pollRun) {
	defer close(run.done)
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	shuttingDown := c.h.ShuttingDown()
	for {
		st := c.ready(ctx)
		if ctx.Err() != nil {
			return // подписчиков нет: результат прерванного прогона не нужен
		}
		c.publish(run, st)
		select {
		case <-shuttingDown:
			if st != grpchealth.StatusNotServing {
				continue // следующий прогон сразу даст NOT_SERVING
			}
			return
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-shuttingDown:
		}
	}
}

// publish сохраняет результат опроса и будит подписчиков при смене.
// onChange в grpchealth не блокируется; вызывается вне блокировки.
func (c *healthChecker) publish(run *pollRun, st grpchealth.Status) {
	c.mu.Lock()
	if c.poll != run {
		c.mu.Unlock()
		return // опрос уже заменён или снят
	}
	changed := !c.lastSet || c.last != st
	c.last, c.lastSet = st, true
	var notify []func()
	if changed {
		notify = make([]func(), 0, len(c.subs))
		for _, fn := range c.subs {
			notify = append(notify, fn)
		}
	}
	c.mu.Unlock()
	select {
	case <-run.first:
	default:
		close(run.first)
	}
	for _, fn := range notify {
		fn()
	}
}

// hasService сообщает, есть ли на сервере процедуры сервиса service
// ("pkg.Svc").
func (r *registry) hasService(service string) bool {
	r.load()
	_, ok := r.services[service]
	return ok
}

// serviceOf — "pkg.Svc" из "/pkg.Svc/Method".
func serviceOf(procedure string) string {
	s := strings.TrimPrefix(procedure, "/")
	if i := strings.LastIndexByte(s, '/'); i >= 0 {
		return s[:i]
	}
	return s
}
