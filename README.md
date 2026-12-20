# go-platform-connect

Адаптер [connect-go](https://connectrpc.com/docs/go/getting-started) v2 к серверу платформы [go-platform-httpserver](https://github.com/a1exv1/go-platform-httpserver). Сервис пишет обработчики `Method(ctx, *Req) (*Resp, error)` и возвращает доменные ошибки; адаптер один раз делает остальное:

- переводит ошибки в коды, и клиенту не уходит ни одна внутренняя ошибка и ни один стек;
- сообщает ядру итог RPC: уровень access-log, `error.type` метрики и спана, атрибуты `rpc.*` — по коду, а не по HTTP 200 gRPC;
- восстанавливается после паники;
- снимает дедлайны сервера со стримов и завершает их в начале остановки, а унарные вызовы дорабатывают;
- отвечает по `grpc.health.v1` (`Check` и `Watch`) поверх `health` из [go-platform-core](https://github.com/a1exv1/go-platform-core).

Connect, gRPC и gRPC-Web работают на одном порту ядра. Пакет — `connectx`. В графе пакетов нет grpc-go, connect-go v1, OTel SDK и Prometheus (`internal/archtest`).

| API | Назначение |
|---|---|
| `NewServer(opts...)` | `*connect.Server` с платформенной цепочкой перехватчиков; опции `WithErrorMapper`, `WithInterceptors`, `WithLogger` |
| `Mount(srv, cs, opts...)` | монтирование на `*httpserver.Server`; `opts` — `connecthttp.Option` (лимиты, сжатие) |
| `RegisterHealth(cs, h, opts...)` | `grpc.health.v1` поверх `*health.Health`; опция `WithHealthPollInterval` |
| `CORSAllowedHeaders()`, `CORSExposedHeaders()` | заголовки протоколов для `httpserver.WithCORSHeaders` |

## Установка

```sh
go get github.com/a1exv1/go-platform-connect@latest
```

Требуется Go 1.26 или новее. Модуль требует `go-platform-httpserver` ≥ v0.1.1, `go-platform-core` ≥ v0.5.0, `connectrpc.com/connect/v2` и `connectrpc.com/grpchealth/v2`.

## Пример

```go
import (
	connectx "github.com/a1exv1/go-platform-connect"
	httpserver "github.com/a1exv1/go-platform-httpserver"
)

func run(ctx context.Context, cfg Config, log *slog.Logger) error {
	hl := health.New(health.WithLogger(log))
	dbg, err := httpserver.NewDebug(cfg.Debug, hl, nil, httpserver.WithLogger(log))
	if err != nil {
		return err
	}
	srv, err := httpserver.New(cfg.HTTP, httpserver.WithLogger(log),
		httpserver.WithCORSHeaders(connectx.CORSAllowedHeaders(), connectx.CORSExposedHeaders()))
	if err != nil {
		return err
	}

	cs := connectx.NewServer(
		connectx.WithLogger(log),
		connectx.WithErrorMapper(mapError),             // доменные ошибки → коды
		connectx.WithInterceptors(authInterceptor),     // проверка подлинности сервиса
	)
	ordersv1connect.RegisterOrdersServiceHandler(cs, svc) // сгенерированный код
	connectx.RegisterHealth(cs, hl)
	connectx.Mount(srv, cs) // после всех регистраций, до Start

	app := lifecycle.New(
		lifecycle.ServicePreset(),
		lifecycle.WithLogger(log),
		lifecycle.OnStarted(hl.MarkStarted),
		lifecycle.OnShutdown(hl.MarkShuttingDown), // /readyz 503, Watch — NOT_SERVING
		lifecycle.OnShutdown(srv.Drain),           // Connection: close и GOAWAY
	)
	app.Add("debug", dbg)
	app.Add("http", srv)
	return app.Run(ctx)
}

var errOrderNotFound = errors.New("order not found")

// mapError — единственное место перевода доменных ошибок.
func mapError(_ context.Context, err error) *connect.Error {
	if errors.Is(err, errOrderNotFound) {
		return connect.NewError(connect.CodeNotFound, "order not found")
	}
	return nil // не моя ошибка: клиент получит Internal без сообщения
}
```

Компилируемые версии — `Example`, `ExampleWithErrorMapper`, `ExampleRegisterHealth` в [example_test.go](example_test.go). Полный сервис с унарными процедурами, серверным стримом, переводом ошибки, перехватчиком ключа, health и debug-сервером — модуль [examples/](examples/service/main.go); его тест полного цикла — условие выпуска.

Переменных окружения у модуля нет: конфиг сервера читает ядро (`HTTP_*`, `DEBUG_*`, README `go-platform-httpserver`).

## Цепочка перехватчиков

Снаружи внутрь, порядок фиксирован и покрыт тестом:

1. **итог** — `httpserver.SetOutcome` (HTTP-эквивалент кода, код, причина, уровень) и атрибуты `rpc.system.name`, `rpc.method`, `rpc.status_code` в спан ядра;
2. **перевод ошибок** (ниже);
3. **recover** — паника → `Internal` без сообщения, стек в лог (Error, `connect handler panic`), значение паники — в `err` access-log. `http.ErrAbortHandler` пробрасывается: ядро обрывает поток;
4. **`WithInterceptors`** — перехватчики сервиса в порядке передачи;
5. обработчик.

### Перевод ошибок

| Ошибка обработчика | Клиент получает |
|---|---|
| `*connect.Error` из `Receive`/`Send` потока (её создаёт connect-go: чтение тела, кодек) | код без сообщения; `InvalidArgument` и `ResourceExhausted` от `Receive` — с сообщением (оно о данных клиента) |
| `*connect.Error` сервиса (`connect.NewError`, в том числе обёрнутая `%w`) | как есть: код, сообщение, детали |
| удалённая `*connect.Error` (ответ исходящего вызова, `IsRemote`), в том числе обёрнутая | дальше по таблице: код и сообщение соседа не уходят |
| `context.Canceled`/`DeadlineExceeded` или удалённая, когда отменён или истёк ctx **самого запроса** | `Canceled`/`DeadlineExceeded` по `ctx.Err()`, без сообщения |
| те же ошибки при живом ctx запроса (таймаут исходящего вызова) | дальше по таблице: это сбой сервиса |
| маппер вернул `*connect.Error` | она, даже с кодом `Internal` и сообщением: явное решение сервиса |
| маппер вернул nil, удалённую ошибку или запаниковал; маппера нет | `Internal` без сообщения |

Исходная ошибка остаётся причиной (`WithCause`, даже если у результата маппера своя) и попадает только в `err` access-log, например `internal: billing: context deadline exceeded`.

### Итог RPC

| Код | `Outcome.Status` | Уровень access-log |
|---|---|---|
| OK | 200 | Info |
| `InvalidArgument`, `FailedPrecondition`, `OutOfRange` | 400 | Warn |
| `Unauthenticated` | 401 | Warn |
| `PermissionDenied` | 403 | Warn |
| `NotFound` | 404 | Warn |
| `AlreadyExists`, `Aborted` | 409 | Warn |
| `ResourceExhausted` | 429 | Warn |
| `Canceled` | 499 | Warn |
| `Unimplemented` | 501 | **Warn**: вызов несуществующего метода — ошибка клиента |
| `Unknown`, `Internal`, `DataLoss` | 500 | Error |
| `Unavailable` | 503 | Error |
| `DeadlineExceeded` | 504 | Error |

HTTP-эквивалент — из спецификации протокола Connect; статус спана Error ставит ядро при эквиваленте ≥ 500 (это ровно серверные ошибки semconv RPC). Ответ gRPC остаётся HTTP 200: `status` в access-log — настоящий статус ответа, код — в поле `code`.

**Значение `error.type` и `code` — в верхнем регистре** (`NOT_FOUND`, `DEADLINE_EXCEEDED`): по semconv v1.45 `error.type` равен `rpc.status_code`, а тот пишется именем кода в верхнем регистре. Строчная запись протокола Connect (`not_found`) — только в теле ответа. Отмена различается по системе: `CANCELLED` для gRPC и gRPC-Web, `CANCELED` для Connect ([ADR 0002](docs/adr/0002-implementation-clarifications.md), пункт 1).

**Неизвестная процедура** известного сервиса проходит ту же цепочку (`Unimplemented`, Warn). Чтобы сырой путь не раздувал кардинальность, `rpc.method` — `_OTHER`, `http.route` и имя спана — шаблон сервиса (`/pkg.Svc/`); путь — только в атрибуте `rpc.method_original` и `path` access-log.

**Ошибки транспорта до перехватчиков** (неверный или истёкший `Grpc-Timeout`, неизвестное сжатие) тоже дают итог: `Mount` берёт код из `Grpc-Status` ответа. Connect в таком случае отвечает HTTP-статусом не 200, ядро видит его, но поля `code` в access-log нет.

**304** (`connecthttp.NewNotModifiedError`) — успех только у Connect GET; в остальных случаях клиент получает `Unknown`, итог — `UNKNOWN`.

## Стримы и остановка

- `Mount` оборачивает стриминговые процедуры в `httpserver.LongLived`: `ReadTimeout` и `WriteTimeout` сервера (в HTTP/2 — на поток) их не обрывают. Унарные сохраняют защиту.
- Ctx стрима отменяется, когда сервер начинает `Stop` (`httpserver.Stopping`), и клиент переподключается к другому поду (GOAWAY уже ушёл через `Drain`). Обработчик стрима должен следить за `ctx.Done()`; код решает он: вернув ошибку ctx — `Canceled`, а `Watch` health завершается чисто (OK).
- Унарные вызовы дорабатывают в бюджете `Stop`.
- Bidi по HTTP/1.1 — 505 (поведение `connecthttp`); нужен h2c или HTTP/2.
- Таймаут из заголовка клиента (`Connect-Timeout-Ms`, `Grpc-Timeout`) сверху ограничен только `WriteTimeout` сервера (для унарных).

## Health

`RegisterHealth(cs, h)` регистрирует `grpc.health.v1.Health`:

- **`Check`**: пустой сервис и сервисы, зарегистрированные на `cs`, — `SERVING`, если `h.Ready(ctx).OK`, иначе `NOT_SERVING` (до `MarkStarted` и после `MarkShuttingDown`); прочие — `NotFound` (в `Watch` — `SERVICE_UNKNOWN`, без опроса). Каждый вызов — свежий прогон readiness-проверок.
- **`Watch`** нужен клиентам grpc-go с health-checking на стороне клиента (`healthCheckConfig`): `Unimplemented` они считают «проверка выключена» и шлют трафик на неготовый под. Подписчик сразу получает статус, затем только смену. Статус берётся из **одного общего опроса** `h.Ready` с интервалом `WithHealthPollInterval` (по умолчанию 5s): опрос идёт, только пока есть подписчики, и даёт один прогон проверок за интервал, сколько бы их ни было. Подписчик, пришедший между прогонами, получает последний результат (устаревание — не больше интервала).
- **Остановка**: `MarkShuttingDown` (хук `OnShutdown`) сразу даёт подписчикам `NOT_SERVING`, без ожидания интервала; стрим `Watch` завершается (OK) в начале `Stop`.
- `RegisterHealth` вызывается **до** `Mount`: процедуры, зарегистрированные позже, не смонтированы, и сервер ответит на них 404.

## Лимиты

`connecthttp` по умолчанию: 4 МиБ на входящее сообщение (больше — `ResourceExhausted`), исходящие без лимита, gzip. Меняются опциями `Mount`: `connecthttp.WithReadMaxBytes`, `WithSendMaxBytes`, `WithCompressMinBytes`.

## Рецепты

Зависимости ниже не входят в модуль: сервис подключает их сам.

### Protovalidate

```go
import "connectrpc.com/validate" // v0.9+, без /v2: поддерживает connect-go v2

cs := connectx.NewServer(connectx.WithInterceptors(validate.NewServerInterceptor()))
```

Ошибка валидации — `InvalidArgument` с деталями `buf.validate.Violations`: её создаёт перехватчик, адаптер передаёт её как есть.

### Reflection

```go
import "connectrpc.com/grpcreflect/v2"

grpcreflect.Register(cs) // до connectx.Mount
```

Reflection раскрывает схему API: на сервисе на границе сети включайте её осознанно.

### Метрики `rpc.*` через otelconnect

```go
import "connectrpc.com/otelconnect" // v0.12+, без /v2

i, err := otelconnect.NewServerInterceptor()
if err != nil {
	return err
}
cs := connectx.NewServer(connectx.WithInterceptors(i))
```

Оговорки: otelconnect создаёт **второй спан** на вызов (под спаном ядра), пишет имена semconv v1.43 (`rpc.response.status_code` вместо `rpc.status_code`) и тянет в граф connect-go v1. Без него ядро уже даёт `http.server.request.duration` с `error.type` по коду RPC и `http.route` = процедура.

### CORS для браузерных клиентов

```go
srv, err := httpserver.New(cfg.HTTP,
	httpserver.WithCORSHeaders(connectx.CORSAllowedHeaders(), connectx.CORSExposedHeaders()))
```

Источники — `HTTP_CORS_ALLOWED_ORIGINS` ядра. Заголовки протоколов: `Content-Type`, `Connect-Protocol-Version`, `Connect-Timeout-Ms`, `Grpc-Timeout`, `X-Grpc-Web`, `X-User-Agent`; открытые — `Grpc-Status`, `Grpc-Message`, `Grpc-Status-Details-Bin`. Свои заголовки (`Authorization`) — в `HTTP_CORS_ALLOWED_HEADERS`.

### REST-пути из `google.api.http`

Транскодер vanguard — на под-mux ядра; рецепт и рабочий пример — README [go-platform-httpserver](https://github.com/a1exv1/go-platform-httpserver#rest-пути-из-googleapihttp). Перехватчики `connectx.NewServer` срабатывают и для REST: vanguard вызывает процедуры через `connect.Server.Call`. vanguard — alpha и тянет grpc-go в граф модулей; в золотой путь не входит.

## Направление импортов

`connectx` импортирует из платформы только публичные пакеты `go-platform-httpserver` и `go-platform-core/health`; из Connect — `connect/v2`, `connecthttp`, `grpchealth/v2`; из OTel — только API (`trace`, `semconv/v1.45.0`). `internal/archtest` проверяет граф пакетов: без `google.golang.org/grpc`, connect-go v1, `otelconnect`, `validate`, `vanguard`, OTel SDK, `contrib`, Prometheus, `otelx`, `pg`; из ядра — только публичный пакет. SDK OTel есть в `go.mod` только ради тестов.

## Разработка

Нужен [Task](https://taskfile.dev) v3.55.0 или новее.

```sh
task lint test   # после каждого изменения
task cover vuln  # перед релизом
task --list      # все задачи
```

Общие задачи, версии инструментов и эталон golangci-lint живут в [go-platform-ci](https://github.com/a1exv1/go-platform-ci): `Taskfile.yml` подключает его `taskfiles/go.yml` по тегу, CI вызывает его reusable workflow той же версии. `.golangci.yml` собирается задачей `lint-config` из эталона и [.golangci.local.yml](.golangci.local.yml) и не коммитится.

`examples/` — отдельный модуль (`replace ../`): сгенерированный код примера и плагины protoc не попадают в `go.mod` библиотеки. Те же задачи запускаются в `examples/`; после правки `examples/testdata/proto` — `task generate` там же. Временные меры CI для второго модуля — [ADR 0002](docs/adr/0002-implementation-clarifications.md), пункт 12.

Renovate (пресет `library` из go-platform-ci) обновляет версию go-platform-ci, а в `go.mod` открывает только PR `[SECURITY]`. Остальные зависимости поднимаются вручную (`task deps-outdated`, `go get <модуль>@<версия>`, `task tidy`): каждая версия в `go.mod` становится минимальной для всех сервисов.

## Выпуск

Раздел `## [X.Y.Z] - <дата UTC>` и ссылки внизу `CHANGELOG.md` попадают в `main` через PR; когда CI на этом коммите зелёный, выпуск запускается кнопкой: Actions → `release` → Run workflow на `main` с `version: vX.Y.Z`. Тег и GitHub Release создаёт только этот workflow.

## Документы

- [Спецификация](docs/superpowers/specs/2026-12-20-connect-design.md)
- [План v0.1](docs/superpowers/plans/2026-12-20-connect-v0.1.md)
- [Решения (ADR)](docs/adr/): [0001 — проверенный стек](docs/adr/0001-verified-stack.md), [0002 — уточнения при сверке и реализации](docs/adr/0002-implementation-clarifications.md)
- [Соглашения платформы](https://github.com/a1exv1/go-platform-template/blob/main/docs/platform/conventions.md) (репозиторий `go-platform-template`)
- [CHANGELOG](CHANGELOG.md)

## Лицензия

MIT, см. [LICENSE](LICENSE).
