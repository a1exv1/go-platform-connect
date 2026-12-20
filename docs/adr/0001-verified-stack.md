# 0001. Проверенный стек

Статус: принято · 2026-12-20

Стек адаптера совпадает со стеком ядра; поведение connect-go v2, экосистемы Connect, `net/http` и OTel проверено и записано в [ADR 0001 `go-platform-httpserver`](https://github.com/a1exv1/go-platform-httpserver/blob/main/docs/adr/0001-verified-stack.md). Здесь — только версии на дату выпуска адаптера и то, что проверено сверх него.

## Версии

Проверено 2026-12-20 по `proxy.golang.org` (`@latest`) и исходникам модулей.

| Модуль | Версия | Статус | Роль |
|---|---|---|---|
| Go | 1.27.5 (stable), 1.26.12 (oldstable) | — | `go 1.26`, CI на обеих |
| `connectrpc.com/connect/v2` | v2.2.0 (2026-12-09) | stable | зависимость |
| `connectrpc.com/grpchealth/v2` | v2.1.0 (2026-11-12) | stable | зависимость |
| `github.com/a1exv1/go-platform-httpserver` | v0.1.1 (2026-12-20) | v0 | зависимость, только публичный API |
| `github.com/a1exv1/go-platform-core` | v0.5.0 (2026-12-19) | v0 | зависимость (`health`, `ShuttingDown`) |
| `go.opentelemetry.io/otel` (+`trace`, `semconv/v1.45.0`) | v1.48.0 | stable | зависимость (API) |
| `google.golang.org/protobuf` | v1.36.12 | stable | транзитивно (connect, grpchealth) |
| `connectrpc.com/grpcreflect/v2` | v2.0.0 | stable | рецепт |
| `connectrpc.com/otelconnect` | v0.12.1 | v0 | рецепт, не зависимость |
| `connectrpc.com/validate` | v0.9.0 | v0 | рецепт, не зависимость |
| `connectrpc.com/vanguard` | v0.6.0 | alpha | рецепт ядра, не зависимость |
| `go-platform-ci` | v0.5.0 | — | общий CI (v0.6.0 не выпущен) |

## Проверено сверх ADR 0001 ядра

- **`connect.Server.SetUnknownHandler`** (v2.2.0): без него неизвестная процедура получает `Unimplemented` прямо из `Server.Call`, в обход перехватчиков; обработчик, заданный им, оборачивается цепочкой. `connecthttp.Mount` ставит запасной шаблон `/pkg.Svc/` на каждый сервис; GET туда — 404 без вызова `Call`.
- **`connecthttp` переводит ошибки сам** (`scrubHandlerError`): локальная `*connect.Error` уходит как есть, удалённая (`IsRemote`, в том числе обёрнутая) — `Internal` без сообщения или код по `ctx.Err()`, прочие — `Unknown` или код контекста. Адаптер делает перевод до транспорта, чтобы итог в логах и телеметрии совпадал с ответом.
- **Код → HTTP** протокола Connect (`connectCodeToHTTP`): canceled 499, unknown 500, invalid_argument 400, deadline_exceeded 504, not_found 404, already_exists 409, permission_denied 403, resource_exhausted 429, failed_precondition 400, aborted 409, out_of_range 400, unimplemented 501, internal 500, unavailable 503, data_loss 500, unauthenticated 401.
- **`grpchealth/v2` v2.1.0**: `Register(*connect.Server, Checker)`; если `Checker` реализует `Watcher` (`Watch(ctx, req, onChange) (stop, error)`), `Watch` работает: сразу `Check` и отправка, затем `Check` на каждое `onChange`, отправка только при смене; по `ctx.Done()` обработчик возвращает nil. `Check` с ошибкой `NotFound` в `Watch` даёт `SERVICE_UNKNOWN`.
- **semconv v1.45.0** ([connect-rpc.md](https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/rpc/connect-rpc.md), [grpc.md](https://github.com/open-telemetry/semantic-conventions/blob/v1.45.0/docs/rpc/grpc.md)): `rpc.system.name` (`connectrpc`, `grpc`), `rpc.method` (нераспознанный — `_OTHER`), `rpc.method_original`, `rpc.status_code` (`OK`, `DEADLINE_EXCEEDED`) — Stable; `error.type` равен коду статуса RPC.
- **`core/health` v0.5.0**: `ShuttingDown() <-chan struct{}` закрывается в `MarkShuttingDown`; к моменту закрытия `Ready` уже «не готов». `Ready` не кэширует результат.
- **CORS** (документация connectrpc.com/docs/cors на 2026-12-20, совпадает с `connectrpc.com/cors` v0.1.0): разрешённые `Content-Type`, `Connect-Protocol-Version`, `Connect-Timeout-Ms`, `Grpc-Timeout`, `X-Grpc-Web`, `X-User-Agent`; открытые `Grpc-Status`, `Grpc-Message`, `Grpc-Status-Details-Bin`.
