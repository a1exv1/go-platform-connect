# go-platform-connect — дизайн

Статус: утверждена · 2026-12-20 · сверена с выпущенным ядром `go-platform-httpserver` v0.1.1, `go-platform-core` v0.5.0, `connectrpc.com/connect/v2` v2.2.0, `connectrpc.com/grpchealth/v2` v2.1.0 ([ADR 0001](../../adr/0001-verified-stack.md)); уточнения при сверке и реализации — [ADR 0002](../../adr/0002-implementation-clarifications.md)

Модуль `github.com/a1exv1/go-platform-connect`, пакет `connectx`. Адаптер connect-go v2 к ядру `go-platform-httpserver`. Пользуется только публичным API ядра (спецификация ядра, раздел «Что ядро обещает адаптеру RPC»). Проверенный стек — [ADR 0001](../../adr/0001-verified-stack.md) со ссылкой на ADR 0001 `go-platform-httpserver`.

## Зачем

Сервис золотого пути пишет обработчики `Method(ctx, *Req) (*Resp, error)` и возвращает доменные ошибки. Всё остальное — перевод ошибок в коды, паники, итог RPC для логов и метрик, health по `grpc.health.v1`, стримы и остановка — один раз в адаптере.

## Цели

- Прикладной обработчик не импортирует рантайм RPC (стримы — исключение: у них сгенерированные типы потоков).
- Перевод ошибок — одна функция сервиса.
- Ни одна внутренняя ошибка, ни один стек не уходят клиенту.
- Итог RPC виден ядру: уровень access-log и `error.type` по коду, а не по HTTP 200.
- Стримы переживают таймауты сервера и завершаются в начале остановки; унарные дорабатывают.

## Не цели

- protovalidate, reflection, vanguard, otelconnect — рецепты в README (не зависимости).
- Проверка подлинности — только место (`WithInterceptors`).
- Клиенты Connect (исходящие вызовы) — будущий модуль.
- WebSocket (`connecthttp.WithWebSocket`) — не включается.

## Зависимости

`connectrpc.com/connect/v2` v2.2.0, `connectrpc.com/grpchealth/v2` v2.1.0, `go-platform-httpserver` v0.1.1, `go-platform-core` v0.5.0 (`health`), OTel API (`trace`, `attribute`, `semconv/v1.45.0`). Без otelconnect (v0, линкует connect v1, второй спан на вызов). OTel SDK — только в тестах.

## API

```go
// NewServer — connect.Server с платформенной цепочкой перехватчиков и
// обработчиком неизвестных процедур (Unimplemented через ту же цепочку).
func NewServer(opts ...Option) *connect.Server

// Mount монтирует cs на сервер ядра (connecthttp.Mount). Стриминговые
// процедуры (по cs.Specs()) оборачиваются в httpserver.LongLived, их ctx
// отменяется по httpserver.Stopping. opts — connecthttp.Option (лимиты, сжатие).
func Mount(srv *httpserver.Server, cs *connect.Server, opts ...connecthttp.Option)

// RegisterHealth регистрирует grpc.health.v1 на cs поверх h. Вызывается до
// Mount: маршруты берутся из cs.Specs() в момент Mount.
func RegisterHealth(cs *connect.Server, h *health.Health, opts ...HealthOption)

type HealthOption func(*healthOptions)

// WithHealthPollInterval — интервал общего опроса для Watch (по умолчанию
// 5s). Неположительный — паника.
func WithHealthPollInterval(d time.Duration) HealthOption

// Заголовки протоколов Connect и gRPC-Web для httpserver.WithCORSHeaders
// (значения — документация connectrpc.com/docs/cors).
func CORSAllowedHeaders() []string // Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, Grpc-Timeout, X-Grpc-Web, X-User-Agent
func CORSExposedHeaders() []string // Grpc-Status, Grpc-Message, Grpc-Status-Details-Bin

type Option func(*options)

// WithErrorMapper — перевод доменных ошибок. nil-результат — «не моё».
// Что вернул маппер, то уходит клиенту, включая сообщение и детали, даже
// с кодом Internal/Unknown: это явное решение сервиса. nil-функция — паника.
func WithErrorMapper(func(ctx context.Context, err error) *connect.Error) Option
// WithInterceptors — перехватчики сервиса (проверка подлинности, валидация)
// внутри платформенной цепочки, в порядке передачи. nil-элемент — паника.
func WithInterceptors(...connect.ServerInterceptor) Option
func WithLogger(*slog.Logger) Option // nil — slog.Default()
```

## Цепочка перехватчиков

Снаружи внутрь:

1. **outcome** — после вызова: `httpserver.SetOutcome(ctx, Outcome{Status: <HTTP-эквивалент кода>, Code: <код>, Err: <причина>, Level: <уровень>})`; в спан ядра (`trace.SpanFromContext`) — `rpc.system.name` (`connectrpc` или `grpc` по `CallInfo.Protocol`; gRPC-Web — `grpc`), `rpc.method` (`pkg.Svc/Method`; неизвестная процедура — `_OTHER` и `rpc.method_original` с путём), `rpc.status_code` (`"OK"`, `"NOT_FOUND"`…). Все в semconv v1.45 — Stable. Успех — `Code` пустой (`error.type` не ставится).
2. **errors**:
   0. `*connect.Error`, которую вернули `Receive`, `Send` или `SendHeaders` потока (connect-go создаёт её из внутренней ошибки: чтение тела, кодек), — код без сообщения, исходная — причиной: в сообщении бывает адрес пода или текст кодека. Исключение — `InvalidArgument` и `ResourceExhausted` от `Receive`: они о данных самого клиента и сообщение сохраняют;
   1. `*connect.Error`, найденный через `errors.As` и не помеченный `IsRemote`, — как есть (сообщение и детали автор задал сам). Удалённая ошибка (ответ исходящего вызова, в том числе обёрнутая `fmt.Errorf("billing: %w", err)`) считается необработанной и идёт дальше: код и сообщение соседнего сервиса клиенту не уходят. Адаптер проверяет это сам, не полагаясь на connect-go;
   2. ctx самого запроса отменён или истёк (`ctx.Err() != nil`), а ошибка — `context.Canceled`/`DeadlineExceeded` или удалённая — `CodeCanceled`/`CodeDeadlineExceeded` по `ctx.Err()` без сообщения. Те же ошибки при живом ctx запроса (таймаут исходящего вызова) — внутренний сбой: идут в маппер, иначе Internal;
   3. маппер; результат не nil и не удалённый — уходит как есть, исходная ошибка — причиной (`WithCause`), даже если у результата своя причина. Удалённый результат маппера — Internal (connect-go всё равно не отправил бы его). Паника маппера — Internal без сообщения, стек в лог;
   4. иначе — `connect.NewError(CodeInternal, "")` с причиной; оригинал попадает в access-log через `Outcome.Err`.
3. **recover** — паника → `CodeInternal` без сообщения; стек — в лог (Error); значение паники — в `Outcome.Err`. `http.ErrAbortHandler` не логируется и пробрасывается дальше: ядро обрывает поток.
4. **`WithInterceptors`**.
5. обработчик.

**Код в `Outcome.Code`** — UPPER_SNAKE, как `rpc.status_code` в semconv v1.45 (`NOT_FOUND`, `DEADLINE_EXCEEDED`): `error.type` в спане, метрике и `code` в access-log совпадают с кодом статуса RPC. Строчная запись протокола Connect (`not_found`) остаётся только в теле ответа. Один перевод кода в строку, тест — на все коды.

Таблица «код → HTTP-эквивалент» — из спецификации протокола Connect; закрепляется тестом. Уровень access-log: Error — `Internal`, `Unknown`, `DataLoss`, `Unavailable`, `DeadlineExceeded`; остальные коды ошибок, включая `Unimplemented` (вызов несуществующего метода — ошибка клиента), — Warn через `Outcome.Level`. `Outcome.Status` — по таблице протокола (`Unimplemented` — 501, статус спана Error по semconv RPC).

**Неизвестные процедуры.** Без обработчика `connect.Server` отвечает `Unimplemented` в обход перехватчиков: итога нет, у gRPC — 200 и Info. `NewServer` ставит `SetUnknownHandler`, и цепочка срабатывает. Кардинальность: имя спана и `http.route` — шаблон сервиса (`/pkg.Svc/`), `rpc.method` — `_OTHER`; сырой путь — только в `rpc.method_original` и `path` access-log.

**Ошибки транспорта до цепочки.** Неверный или истёкший `Grpc-Timeout`/`Connect-Timeout-Ms`, неизвестное сжатие — connect-go отвечает до `Server.Call`, перехватчики не срабатывают. Для gRPC и gRPC-Web ответ — HTTP 200, поэтому `Mount` оборачивает обработчики: если цепочка итог не сообщила, а в ответе есть `Grpc-Status` (заголовок или трейлер), итог и атрибуты `rpc.*` выставляются по нему. Connect при такой ошибке отвечает HTTP-статусом не 200, и ядро видит сбой по статусу (`code` в access-log тогда нет).

**304** — успех только у Connect GET (`connecthttp.NewNotModifiedError`); в остальных протоколах и методах клиент получает `Unknown`, и итог — `UNKNOWN`.

## Стримы и остановка

- Таймауты сервера в HTTP/2 действуют на поток; `Mount` снимает их для стриминговых процедур через `httpserver.LongLived`.
- ctx стрима отменяется, когда закрывается `httpserver.Stopping(ctx)`, и клиент переподключается к другому поду (GOAWAY уже ушёл через `Drain`). Код, который он получит, решает обработчик: вернув ошибку ctx — `Canceled`; `Watch` health завершается чисто (OK). Унарные вызовы дорабатывают в бюджете `Stop`.
- Запасной шаблон сервиса (`/pkg.Svc/`, неизвестные процедуры) — без `LongLived`.
- Bidi по HTTP/1.x — 505 (поведение `connecthttp`).

### Health Watch

Клиенты grpc-go с health-checking на стороне клиента (`healthCheckConfig` в service config) подписываются на `Watch`, а не вызывают `Check`; `Unimplemented` на `Watch` grpc-go трактует как «проверка выключена» и шлёт трафик на под, который уже не готов. Поэтому `Watch` реализуется.

- **`Check`**: пустой сервис и сервисы из `cs.Specs()` (собираются при первом вызове: к нему регистрация закончена) — SERVING, если `h.Ready(ctx).OK`, иначе NOT_SERVING; прочие — `NotFound` (в `Watch` — SERVICE_UNKNOWN; такая подписка опрос не запускает).
- **Через `grpchealth.Watcher`.** `grpchealth/v2` v2.1.0 сам ведёт цикл `Watch`: отправляет текущий статус сразу и на каждое `onChange` снова вызывает `Check` для каждого подписчика, отправляя только смену. Адаптер реализует `Watcher`: `onChange` зовёт общий опрос, а `Check`, вызванный внутри `Watch` (определяется по `connect.CallInfoForServerContext(ctx).Spec.Procedure`), отвечает из результата опроса, а не прогоном проверок. Унарный `Check` всегда вызывает `h.Ready`. Зависимость от устройства grpchealth v2.1.0 закреплена тестом.
- **Один опрос на `RegisterHealth`**, общий для всех подписчиков: горутина запускается с первым подписчиком и останавливается с последним (stop ждёт её выхода); число проверок не растёт с числом клиентов. Интервал — `WithHealthPollInterval` (по умолчанию 5s; неположительное — паника; godoc: опрос гоняет readiness-проверки зависимостей только пока есть подписчики `Watch`).
- **Свежесть.** Первый подписчик получает результат свежего прогона `h.Ready`; подписчик, пришедший между прогонами, — последний результат (устаревание не больше интервала опроса).
- **`core/health` не кэширует результат `Ready`**: одновременные вызовы делят один запуск проверки, но вызов после его завершения запускает проверки заново. Значит, каждый тик опроса — прогон readiness-проверок; один общий опрос — один прогон за интервал на под, сверх проб Kubernetes.
- **Начало остановки — мгновенно**, не по опросу: `MarkShuttingDown` вызывается в `OnShutdown` до паузы drain и закрывает `h.ShuttingDown()` (`core` v0.5.0, ADR 0019 `core`). Подписчики сразу получают NOT_SERVING, опрос прекращается (состояние необратимо), стрим закрывается по `httpserver.Stopping`.
- **`RegisterHealth` после `Mount`** не определяется (`connect.Server` не сообщает о монтировании): процедуры health зарегистрированы, но не смонтированы — сервер ядра отвечает 404. Это сказано в godoc и закреплено тестом.

Тесты: первый ответ сразу; смена статуса по опросу; NOT_SERVING сразу после `MarkShuttingDown` (без ожидания интервала); N подписчиков — один прогон проверки за тик (счётчик в проверке); остановка опроса с последним подписчиком и гонка «ушёл последний — пришёл новый» без утечки горутины; завершение по `Stop`.

## Лимиты

`connecthttp` по умолчанию: 4 МиБ на входящее сообщение, исходящие без лимита, gzip. Меняются опциями `Mount`. Таймаут из заголовка клиента сверху ограничен только `WriteTimeout` сервера (для унарных).

## Рецепты (README)

- protovalidate: `WithInterceptors(validate.NewServerInterceptor())` (`connectrpc.com/validate` v0.9+, без `/v2`).
- reflection: `grpcreflect.Register(cs)` (`connectrpc.com/grpcreflect/v2`).
- otelconnect для метрик `rpc.*`: `WithInterceptors(i)`; оговорка — второй спан на вызов и имена semconv v1.43 (`rpc.response.status_code`).
- CORS: `httpserver.WithCORSHeaders(connectx.CORSAllowedHeaders(), connectx.CORSExposedHeaders())`.
- REST-пути: vanguard на под-mux (пример ядра).

## Тесты

Настоящий сервер ядра на `127.0.0.1:0`, клиенты `connecthttp.NewTransport` (Connect, gRPC по h2c, gRPC-Web), Connect GET; сообщения — well-known types protobuf, без кодогенерации в модуле библиотеки. Перевод ошибок по каждому шагу, включая обёрнутую удалённую ошибку (код и сообщение не уходят) и `DeadlineExceeded` исходящего вызова при живом ctx запроса (Internal) и при истёкшем (DeadlineExceeded); маппер с Internal и сообщением — сообщение уходит; паника; outcome (уровень лога, `error.type`, атрибуты спана, `Unimplemented` — Warn при 501); сто неизвестных путей — один набор меток метрики; `RegisterHealth` до и после `MarkShuttingDown`, неизвестный сервис; стрим отменяется по `Stop`, унарный дорабатывает; стрим живёт дольше `WriteTimeout`; лимит 4 МиБ; значение собственного пропагатора видно в обработчике по Connect и gRPC, при `IgnoreRemoteContext` — нет. archtest: нет `google.golang.org/grpc`, `otelx`, Prometheus, connect v1, внутренностей ядра.

**Пример модуля** (`examples/`, отдельный модуль с `replace ../`): сервис на `core` + `httpserver` + `connectx` с унарной и стриминговой процедурой, переводом доменной ошибки, `RegisterHealth` и debug-сервером. Тест полного цикла — условие выпуска: запуск → запросы по Connect, gRPC и gRPC-Web → открытый стрим и подписка `Watch` → сигнал → `Watch` получает NOT_SERVING → `/readyz` 503 → стрим завершён, унарный доработал → остановка.
