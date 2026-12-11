# vwap-reversion

Сервис торговой стратегии (возврат к VWAP) для учебной практики
"Проектирование информационных систем" (платформа `omsu.7bits.it`). 

- Задание 1: каркас серверного приложения на Go stdlib и эндпоинт проверки состояния `GET /health`. 
- Задание 2: Kafka-интеграция — регистрация сервиса на  
платформе, heartbeat, приём рыночных свечей `market.candle.closed`. 
- Задание 3: сценарии использования, требования и рекомендация `HOLD` на каждую
свежую свечу.
- Задание 4: стратегия возврата к VWAP в памяти — сигналы `BUY`/`SELL`/`HOLD` с
`confidence`, `reason` и `metadata`, прогрев, закрытие позиции в конце торгового дня.
Алгоритм и параметры описаны в разделе «Стратегия» проектного документа.
- Задание 5: PostgreSQL в Docker Compose, версионируемые миграции, хранение свечей,
рекомендаций и состояния стратегии, восстановление состояния после перезапуска и
дедупликация повторной доставки свечи.

**Автор:** Шишин Алексей Олегович
  
**Проектный документ:** [docs/project-description.md](docs/project-description.md)
  
**Диаграммы C4:** [контекст](docs/diagrams/c4-context.svg) · [компоненты сервиса](docs/diagrams/c4-component-service.svg)
  
**Трекер задач:** [GitHub Issues](https://github.com/omsu-informational-systems/alexey-shishin-go/issues)

## Требования к окружению

- Go 1.25.11+ (директива `go` в `go.mod`) — для `go build`, `go vet` и `go test` без Docker.
- Docker и Docker Compose — для сборки и запуска сервиса.
- PostgreSQL 17 — образ `postgres:17-alpine` из `docker-compose.yaml`, отдельно ставить не нужно.
- Внешние зависимости Go — `github.com/segmentio/kafka-go`, `github.com/jackc/pgx/v5`
и `github.com/golang-migrate/migrate/v4`.
- Для подключения к Kafka нужны реальные учётные данные, выданные
преподавателем.
- Учётные данные PostgreSQL (`POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`) задаёте
самостоятельно.

## Переменные окружения


| Переменная                   | Назначение                                                                                        | Дефолт                                |
| ---------------------------- | ------------------------------------------------------------------------------------------------- | ------------------------------------- |
| `PORT`                       | TCP-порт HTTP-сервера                                                                             | `8080`                                |
| `SERVICE_NAME`               | Имя сервиса в ответе `/health` и в событиях регистрации                                           | `vwap-reversion`                      |
| `SERVICE_VERSION`            | Версия в ответе `/health` и в `metadata.appVersion` heartbeat: строгий SemVer 2.0.0 без префикса `v` (см. «Версия сервиса») | `0.1.0`                               |
| `KAFKA_BOOTSTRAP_SERVERS`    | Адрес(а) брокера, через запятую                                                                   | — (обязательна, секрет платформы)     |
| `KAFKA_USERNAME`             | Логин SASL\_SSL/SCRAM-SHA-256                                                                     | — (обязательна, секрет)               |
| `KAFKA_PASSWORD`             | Пароль SASL\_SSL/SCRAM-SHA-256                                                                    | — (обязательна, секрет)               |
| `KAFKA_GROUP_ID`             | Базовый consumer-group id, уникальный для студента. | — (обязательна)                       |
| `CANDLE_TOPIC`               | Топик со свечами `market.candle.closed`                                                           | — (обязательна, выдаёт преподаватель) |
| `TOPIC_REGISTRATION_REQUEST` | Топик запроса регистрации                                                                         | `account.registration.request`        |
| `TOPIC_REGISTRATION_RESULT`  | Топик результата регистрации                                                                      | `account.registration.result`         |
| `TOPIC_HEARTBEAT`            | Топик heartbeat                                                                                   | `account.service.heartbeat`           |
| `TOPIC_RECOMMENDATION_CREATED` | Топик созданных рекомендаций | `strategy.recommendation.created`     |
| `TOPIC_RECOMMENDATION_RESULT` | Топик результатов рекомендаций; сервис только читает его | `strategy.recommendation.result`      |
| `RECOMMENDATION_MAX_CANDLE_AGE` | Максимальный возраст свечи (Go duration, например `45s`) | `50s`                                 |
| `VWAP_WINDOW`                | Ёмкость окна свечей `N` на пару `runId` + тикер в пределах торговой даты, целое не меньше 2          | `30`                                  |
| `VWAP_MIN_CANDLES`           | Минимум свечей текущей даты для расчёта `M`, целое от 2 до `VWAP_WINDOW` | `10`                                  |
| `VWAP_ENTRY_DEVIATION`       | Порог входа: доля отклонения `close` от VWAP, при которой открывается позиция (`0.002` = 0,2 %), больше 0 | `0.002`                               |
| `VWAP_EXIT_DEVIATION`        | Порог выхода: отклонение, при возврате внутрь которого позиция закрывается, от 0 до `VWAP_ENTRY_DEVIATION` (не включая) | `0.0005`                              |
| `VWAP_ENTRY_LOTS`            | Размер входа в лотах (`suggestedQuantity` для `BUY`/`SELL`), целое не меньше 1                    | `1`                                   |
| `VWAP_ALLOW_SHORT`           | Разрешить `SELL` как открытие короткой позиции; при `false` `SELL` только закрывает длинную       | `true`                                |
| `POSTGRES_HOST`              | Хост PostgreSQL | `postgres`                            |
| `POSTGRES_PORT`              | Порт PostgreSQL | `5432`                                |
| `POSTGRES_DB`                | Имя БД              | — (обязательна)                       |
| `POSTGRES_USER`              | Пользователь БД  | — (обязательна)                       |
| `POSTGRES_PASSWORD`          | Пароль пользователя БД  | — (обязательна, секрет)               |
| `POSTGRES_SSLMODE`           | Параметр `sslmode` подключения                                                                    | `disable`                             |
| `POSTGRES_HOST_PORT`         | Порт на `localhost`, на котором опубликован `postgres`; сервис его не читает | `5432`                                |
| `ACCOUNT_SECRET_KEY`         | Секрет аккаунта для регистрации                                                                   | — (обязательна, секрет)               |
| `ACCOUNT_ID`                 | Идентификатор аккаунта                                                                            | — (обязательна)                       |
| `ACCOUNT_NAME`               | Имя аккаунта                                                                                      | — (обязательна)                       |
| `GROUP_ID`                   | Учебная группа, не путать с `KAFKA_GROUP_ID` | — (обязательна)                       |
| `STRATEGY_ID`                | Идентификатор стратегии                                                                           | — (обязательна)                       |
| `STRATEGY_NAME`              | Имя стратегии                                                                                     | — (обязательна)                       |
| `DESCRIPTION`                | Необязательное описание в запросе регистрации                                                     | \`\` (пусто)                          |


Нераспознанное значение переменной — ошибка на старте с её именем. Недопустимое
сочетание параметров стратегии (например, `VWAP_MIN_CANDLES` больше `VWAP_WINDOW`)
останавливает сервис с сообщением, которое называет параметр. Без `POSTGRES_DB`,
`POSTGRES_USER`, `POSTGRES_PASSWORD` не стартует ни сервис, ни `docker compose`.

Пример (имена переменных без секретных значений) — в `.env.example`. Секреты
в Git не хранятся.

## Версия сервиса

`SERVICE_VERSION` — строгий SemVer 2.0.0: `MAJOR.MINOR.PATCH` и необязательные
`-prerelease` и `+build`, без ведущего `v`. Пробелы по краям отбрасываются, пустое или
не заданное значение даёт `0.1.0`. Допустимы `1.2.3`, `1.2.3-rc.1`, `1.2.3+build.5`;
недопустимы `v1.2.3`, `1.2`, `01.2.3`, `1.2.3-`, `latest`.

С недопустимым значением сервис не стартует: в журнале запись «config load failed» с
именем `SERVICE_VERSION` и самим значением, процесс выходит с кодом 1. В compose с
`restart: unless-stopped` это рестарт-цикл, пока значение в `.env` не исправлено.

Git-тег вида `vX.Y.Z` нужно обрезать до `X.Y.Z` до передачи в `SERVICE_VERSION` или в
`--build-arg SERVICE_VERSION` при сборке образа: префикс `v` не принимается. Версия
попадает в поле `version` ответа `/health` и в `metadata.appVersion` heartbeat.

## Сборка и запуск без IDE

Сначала подготовьте переменные окружения — без них сервис завершится на старте:

```bash
cp .env.example .env
```

Заполните значения в `.env`, включая `POSTGRES_DB`, `POSTGRES_USER` и
`POSTGRES_PASSWORD`: в `docker-compose.yaml` они обязательны.

Сервис запускается только через Docker Compose:

```bash
docker compose up -d --build
```

Остановка (graceful shutdown по SIGTERM, `stop_grace_period: 30s`), БД
сохраняется в томе `pgdata`:

```bash
docker compose down
```

Остановка со сбросом БД (том `pgdata` удаляется):

```bash
docker compose down -v
```

## Проверка состояния

```bash
curl -i localhost:8080/health
```

```json
{
  "status": "UP",
  "service": "vwap-reversion",
  "version": "0.1.0",
  "components": {
    "registration": {"status": "UP"},
    "kafka-producer": {"status": "UP"},
    "registration-reader": {"status": "UP"},
    "candle-reader": {"status": "UP"},
    "postgres": {"status": "UP"}
  }
}
```

Компонент `registration` отражает исход регистрации на платформе:
- `UNKNOWN` до ответа
- `UP` после `REGISTERED`
- `DOWN` с `details=reason`
- после `REJECTED`

`kafka-producer`/`registration-reader`/`candle-reader` — отдельные чекеры транспортного уровня Kafka: здоровый heartbeat не маскирует сломанный приём свечей, у каждого канала свой статус.

Компонент `postgres` проверяет БД запросом `Ping` с таймаутом 2 с: `DOWN` с `details`
`database unavailable` и общий `status` `DEGRADED`, если БД не отвечает.

При старте сервис ждёт БД с паузами между попытками.

`/health` доступен без заголовка Authorization.

## Проверка исходящей рекомендации

Перед отправкой в `strategy.recommendation.created` каждая рекомендация проходит
проверку формата сообщения платформы (`internal/processing/internal/messaging`): тип события, версия схемы,
связь с исходной свечой, совпадение `producer`, `accountId`, `strategyId` и `groupId` с
регистрацией, допустимые `signal`, `confidence`, `suggestedQuantity` и `dataQuality`,
непустые обязательные поля, `metadata` как объект. Сообщение, не прошедшее проверку, не
отправляется и не повторяется: в журнале ошибка «recommendation publish failed», позиция
чтения свечи не фиксируется, а строка в таблице `recommendations` остаётся
неопубликованной (`published_at IS NULL`, риск `R-29` в
[docs/requirements.md](docs/requirements.md)). Текст ошибки называет только поля и
правила, без значений: `secretKey` в журнал не попадает.

## Результаты рекомендаций

Сервис читает `strategy.recommendation.result` (`TOPIC_RECOMMENDATION_RESULT`) отдельной
группой `<KAFKA_GROUP_ID>.recommendation-results`. Тема общая для всех студентов
(около 152 877 сообщений на замере 2026-12-07), поэтому чтение начинается с конца темы,
историю сервис не читает; позиция фиксируется пакетно, раз в 2 с.

Результат со своими `accountId` и `strategyId` попадает в журнал записью
«recommendation result received»: `eventId`, `causationId`, `recommendationId`,
`sourceEventId`, `runId`, `ticker`, `sequenceNumber`, `recommendationStatus`,
`statusReason`, `accountSignal`, при наличии `accountExecution` — `executionStatus`,
`executionSide`, `executionQuantity`, а также счётчики `accepted` и `notAccepted` с
начала процесса (в памяти, при перезапуске обнуляются). `recommendationStatus` — открытое
значение: гарантирован только `ACCEPTED`, всё остальное идёт в `notAccepted`. Чужие и неразобранные результаты
пропускаются без записи. Неразобранные, нераспознанные и не прошедшие проверку
результаты дополнительно считаются в `Skipped` (`Tally()`, в памяти, при перезапуске
обнуляется), в журнал этот счётчик не пишется. Состояние стратегии результаты не меняют,
в БД не сохраняются.

Компонента в `/health` у читателя результатов нет, heartbeat не менялся: сбой чтения
виден только в журнале. Пока тема недоступна, при старте повторяется предупреждение
«kafka topic check failed, retrying» (читатель ждёт тему без ограничения по числу
попыток и стартует, когда она появилась); после старта сбой чтения даёт предупреждение
«recommendation result fetch failed, retrying». Позиция фиксируется пакетно, поэтому
сбой commit виден как предупреждение «kafka client error» с `role=consumer`. Свечи,
регистрация и heartbeat от читателя не зависят.

## Состояние и восстановление

В PostgreSQL хранятся свечи, рекомендации, конверт и состояние серий `run_id` + `ticker`.
Схему создают только миграции из `internal/processing/internal/postgres/migrations/`, они применяются при каждом старте.

Свеча обрабатывается так: проверка по `eventId` → решение стратегии → одна транзакция
(свеча, состояние, рекомендация) → публикация → `published_at`. 

Повторно доставленная свеча второй рекомендации не создаёт. 

При старте, до регистрации, сервис восстанавливает все серии и последний `sequenceNumber`. Подробности и ограничения — в разделе [«Хранилище состояния»](docs/project-description.md#хранилище-состояния) проектного документа.

Проверка перезапуска посреди прогона:

```bash
docker compose restart service
docker compose logs service | grep 'strategy state restored'
```

В строке `strategy state restored` поле `series` больше 0, а `metadata.windowSize`
следующей рекомендации продолжает прежний счёт, а не начинается с 1. Аварийный
перезапуск: `docker compose kill -s SIGKILL service`, затем `docker compose up -d service`.

Проверка целостности в `psql`:

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

```sql
select source_event_id, count(*) from recommendations group by source_event_id having count(*) > 1;
select count(*) as orphans from recommendations r left join candles c using (source_event_id) where c.source_event_id is null;
select count(*) as unpublished from recommendations where published_at is null;
```

Ожидается: дублей нет, `orphans` равно 0, `unpublished` равно 0 (кроме случаев из
[«Сброса состояния»](docs/requirements.md#сброс-состояния) и рисков `R-23`, `R-24`, `R-29`).

Сброс состояния: `docker compose down -v` удаляет том `pgdata` целиком; точечный сброс
по `run_id` описан в [«Сбросе состояния»](docs/requirements.md#сброс-состояния).

## Тесты

```bash
go test ./...
```

Kafka-зависимые пакеты тестируются через fake Producer/Consumer — без
обращения к реальному брокеру.

Интеграционные тесты пакетов `postgres` и `ledger` модуля `internal/processing` идут на реальном PostgreSQL:
нужна переменная `POSTGRES_TEST_DSN`, без неё они пропускаются (`t.Skip`). Временный
контейнер на порту 55432 не пересекается с БД из compose:

```bash
docker run --rm -d --name vwap-it-pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17-alpine
POSTGRES_TEST_DSN='postgres://postgres:test@127.0.0.1:55432/postgres?sslmode=disable' go test -v -count=1 ./internal/processing/...
docker stop vwap-it-pg
```

CI на каждый push в `main` и каждый pull request гоняет две job'а:
- **lint**:`golangci-lint fmt --diff` и `golangci-lint run`, версия `v2.15.0`
- **test**:`go build`, `go vet`, `go test -race`. 

В **test** поднимается service-контейнер `postgres:17-alpine`.

## Схемы

Диаграммы C4 (источник — JSON-модели, `.svg` рендерится из них и руками не
правится):

- контекст: [c4-context.svg](docs/diagrams/c4-context.svg), модель [c4-context.json](docs/diagrams/c4-context.json);
- компоненты сервиса: [c4-component-service.svg](docs/diagrams/c4-component-service.svg), модель [c4-component-service.json](docs/diagrams/c4-component-service.json).

Пояснения к схемам — раздел «Схемы» в [docs/project-description.md](docs/project-description.md).
Требования и сценарии использования — [docs/requirements.md](docs/requirements.md) и
[docs/use-cases.md](docs/use-cases.md).
