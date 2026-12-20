# Changelog

Формат — [Keep a Changelog](https://keepachangelog.com/ru/1.1.0/), версии — [SemVer](https://semver.org/lang/ru/).

## [Unreleased]

### Изменено

- Общий CI `go-platform-ci` поднят с `v0.6.0` до `v0.7.0`: общая задача `generate`, настраиваемый срок интеграционных тестов, `.go-arch-lint.yml` в эталоне `.gitignore`. Код модуля и `go.mod` это обновление не затрагивает.
- Общий CI `go-platform-ci` поднят с `v0.7.0` до `v0.8.1`: аннотации замечаний линтера даёт `lint-report`, скачивание инструментов печатает размер и итог, Renovate прибирает `go.sum` вложенных модулей (`gomodTidyAll`).
- Общий CI `go-platform-ci` поднят с `v0.5.0` до `v0.6.0`: линтер проверяет файлы с тегом `integration`, запрещён `http.DefaultServeMux`, `release-check` ждёт конца CI на коммите, итоговая задача `ci-ok` идёт на `ubuntu-slim`. Код модуля и `go.mod` это обновление не затрагивает.
- Проверка уязвимостей по расписанию — ежедневно (было еженедельно), как в соглашениях платформы.
- Renovate читает модуль `examples/` пресетом `go-platform-ci`: локальные обходы из `renovate.json` убраны. Свежесть `examples/gen/` проверяет `generate-check`: генерация запускается из `go:generate`.

### Что сделать руками

Ничего.

## [0.1.0] - 2026-12-20

Первый выпуск. Требует Go 1.26, `github.com/a1exv1/go-platform-httpserver` v0.1.1, `github.com/a1exv1/go-platform-core` v0.5.0, `connectrpc.com/connect/v2` v2.2.0, `connectrpc.com/grpchealth/v2` v2.1.0. Решения — [спецификация](docs/superpowers/specs/2026-12-20-connect-design.md) и [ADR 0001–0002](docs/adr/).

### Добавлено

- **`NewServer(opts...)`** — `*connect.Server` с платформенной цепочкой перехватчиков (порядок покрыт тестом): итог RPC для ядра, перевод ошибок, recover, перехватчики сервиса. Неизвестная процедура известного сервиса проходит ту же цепочку (`Unimplemented`).
- **Опции:** `WithErrorMapper` (перевод доменных ошибок; nil-функция — паника), `WithInterceptors` (nil-элемент — паника), `WithLogger`.
- **Перевод ошибок:** клиенту уходит только `*connect.Error` сервиса или результат маппера; удалённая ошибка исходящего вызова (в том числе обёрнутая), неизвестная ошибка, паника обработчика и маппера — `Internal` без сообщения. Ошибки потока, которые создаёт connect-go (чтение тела, кодек), — код без сообщения. `context.Canceled`/`DeadlineExceeded` дают свой код, только если отменён или истёк ctx самого запроса; при живом ctx это сбой сервиса.
- **Итог RPC:** `httpserver.SetOutcome` с HTTP-эквивалентом кода по протоколу Connect, кодом, причиной для access-log и уровнем (Error для `Internal`, `Unknown`, `DataLoss`, `Unavailable`, `DeadlineExceeded`; Warn для ошибок клиента, включая `Unimplemented` при 501). Атрибуты спана ядра `rpc.system.name`, `rpc.method` (`_OTHER` и `rpc.method_original` для неизвестной процедуры), `rpc.status_code` — semconv v1.45. Итог есть и у ошибок gRPC, которые транспорт отдал до перехватчиков (по `Grpc-Status`); 304 — успех только у Connect GET. Значение `error.type` и `code` — в верхнем регистре, как `rpc.status_code` (`NOT_FOUND`; отмена — `CANCELLED` для gRPC, `CANCELED` для Connect).
- **`Mount(srv, cs, opts...)`** — монтирование на `*httpserver.Server` (Connect, gRPC, gRPC-Web на одном порту): стриминговые процедуры — `httpserver.LongLived` и отмена ctx по `httpserver.Stopping`; унарные дорабатывают в бюджете `Stop`.
- **`RegisterHealth(cs, h, opts...)`** — `grpc.health.v1` поверх `core/health`: `Check` (свежий прогон readiness), `Watch` с одним общим опросом на всех подписчиков (`WithHealthPollInterval`, по умолчанию 5s; запускается с первым подписчиком, останавливается с последним) и `NOT_SERVING` сразу по `MarkShuttingDown`.
- **`CORSAllowedHeaders`, `CORSExposedHeaders`** — заголовки протоколов Connect и gRPC-Web для `httpserver.WithCORSHeaders`.
- Примеры `Example`, `ExampleWithErrorMapper`, `ExampleRegisterHealth`.
- Модуль `examples/`: сервис на `core`, `httpserver` и `connectx` с унарными процедурами и серверным стримом, переводом доменной ошибки, перехватчиком ключа, health и debug-сервером; тест полного цикла (запросы по трём протоколам → стрим и `Watch` → сигнал → `NOT_SERVING` → `/readyz` 503 → стрим завершён, унарный доработал → остановка) — условие выпуска.
- `internal/archtest`: в графе пакетов нет grpc-go, connect-go v1, `otelconnect`, `validate`, `vanguard`, OTel SDK, `contrib`, Prometheus, `otelx`, `pg`; из платформы — только `httpserver` и `core`, из ядра — только публичный пакет.
- README: рецепты protovalidate, reflection, otelconnect (с оговоркой про второй спан), CORS, REST-пути.
- ADR 0001 (проверенный стек), 0002 (уточнения при сверке, реализации и ревью).
- Инфраструктура: общий CI [go-platform-ci](https://github.com/a1exv1/go-platform-ci) `v0.5.0` (workflows `ci` с двумя модулями и `release`, удалённый Taskfile, `.golangci.local.yml`, пресет Renovate `library`), `LICENSE` (MIT).

### Что сделать руками

Ничего: первый выпуск. Сервису: `RegisterHealth` и все `Register<Svc>Handler` — до `Mount`, `Mount` — до `Start`; обработчики стримов следят за `ctx.Done()`.

[Unreleased]: https://github.com/a1exv1/go-platform-connect/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/a1exv1/go-platform-connect/releases/tag/v0.1.0
