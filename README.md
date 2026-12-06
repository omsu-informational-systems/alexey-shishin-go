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
и `github.com/golang-migrate/migrate/v4` (pure Go, без cgo/librdkafka).
- Для подключения к Kafka нужны реальные учётные данные, выданные
преподавателем (см. таблицу переменных ниже) — без них сервис не
запускается (`config.Load()` вернёт ошибку с именем отсутствующей
переменной).
- Учётные данные PostgreSQL (`POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`) задаёте
сами; после первого старта тома `pgdata` смена значений в `.env` БД не меняет — нужен
`docker compose down -v` (данные удалятся).

## Переменные окружения


| Переменная                   | Назначение                                                                                        | Дефолт                                |
| ---------------------------- | ------------------------------------------------------------------------------------------------- | ------------------------------------- |
| `PORT`                       | TCP-порт HTTP-сервера                                                                             | `8080`                                |
| `SERVICE_NAME`               | Имя сервиса в ответе `/health` и в событиях регистрации                                           | `vwap-reversion`                      |
| `SERVICE_VERSION`            | Версия (SemVer) в ответе `/health`                                                                | `0.1.0`                               |
| `KAFKA_BOOTSTRAP_SERVERS`    | Адрес(а) брокера, через запятую                                                                   | — (обязательна, секрет платформы)     |
| `KAFKA_USERNAME`             | Логин SASL\_SSL/SCRAM-SHA-256                                                                     | — (обязательна, секрет)               |
| `KAFKA_PASSWORD`             | Пароль SASL\_SSL/SCRAM-SHA-256                                                                    | — (обязательна, секрет)               |
| `KAFKA_GROUP_ID`             | Базовый consumer-group id, уникальный для студента. | — (обязательна)                       |
| `CANDLE_TOPIC`               | Топик со свечами `market.candle.closed`                                                           | — (обязательна, выдаёт преподаватель) |
| `TOPIC_REGISTRATION_REQUEST` | Топик запроса регистрации                                                                         | `account.registration.request`        |
| `TOPIC_REGISTRATION_RESULT`  | Топик результата регистрации                                                                      | `account.registration.result`         |
| `TOPIC_HEARTBEAT`            | Топик heartbeat                                                                                   | `account.service.heartbeat`           |
| `TOPIC_RECOMMENDATION_CREATED` | Топик созданных рекомендаций (по одной на каждую валидную свечу не старше `RECOMMENDATION_MAX_CANDLE_AGE`) | `strategy.recommendation.created`     |
| `RECOMMENDATION_MAX_CANDLE_AGE` | Максимальный возраст свечи (Go duration, например `20s`): более старую свечу сервис пропускает без рекомендации, `0` отключает проверку; неверное или отрицательное значение — ошибка на старте | `20s`                                 |
| `VWAP_WINDOW`                | Ёмкость окна свечей `N` на пару `runId` + тикер в пределах торговой даты, целое не меньше 2          | `30`                                  |
| `VWAP_MIN_CANDLES`           | Минимум свечей текущей даты для расчёта `M`, целое от 2 до `VWAP_WINDOW`; пока свечей меньше — `HOLD` с признаком прогрева | `10`                                  |
| `VWAP_ENTRY_DEVIATION`       | Порог входа: доля отклонения `close` от VWAP, при которой открывается позиция (`0.002` = 0,2 %), больше 0 | `0.002`                               |
| `VWAP_EXIT_DEVIATION`        | Порог выхода: отклонение, при возврате внутрь которого позиция закрывается, от 0 до `VWAP_ENTRY_DEVIATION` (не включая) | `0.0005`                              |
| `VWAP_ENTRY_LOTS`            | Размер входа в лотах (`suggestedQuantity` для `BUY`/`SELL`), целое не меньше 1                    | `1`                                   |
| `VWAP_ALLOW_SHORT`           | Разрешить `SELL` как открытие короткой позиции; при `false` `SELL` только закрывает длинную       | `true`                                |
| `POSTGRES_HOST`              | Хост PostgreSQL; в compose у `service` перекрыт значением `postgres`                              | `postgres`                            |
| `POSTGRES_PORT`              | Порт PostgreSQL, целое от 1 до 65535; в compose у `service` перекрыт значением `5432`             | `5432`                                |
| `POSTGRES_DB`                | Имя БД; compose создаёт БД с этим именем                                                          | — (обязательна)                       |
| `POSTGRES_USER`              | Пользователь БД; compose создаёт пользователя с этим именем                                       | — (обязательна)                       |
| `POSTGRES_PASSWORD`          | Пароль пользователя БД; в журнал и в ошибки не попадает                                           | — (обязательна, секрет)               |
| `POSTGRES_SSLMODE`           | Параметр `sslmode` подключения                                                                    | `disable`                             |
| `POSTGRES_HOST_PORT`         | Только для compose: порт на `127.0.0.1` хоста, на котором опубликован `postgres`; сервис его не читает | `5432`                                |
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

В `docker-compose.yaml` у `service` заданы `POSTGRES_HOST=postgres` и `POSTGRES_PORT=5432`:
они перекрывают `.env`. `POSTGRES_HOST_PORT` меняет только порт публикации `postgres`
на `127.0.0.1` хоста.

Пример (имена переменных без секретных значений) — в `.env.example`. Секреты
в Git не хранятся.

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

Команда собирает образ `vwap-reversion` и поднимает `postgres` и `service`.
`service` стартует после того, как `postgres` станет `healthy`. Миграции
применяются при каждом старте сервиса. Логи:

```bash
docker compose logs -f service
```

Одиночный `docker run` не подходит: имя `postgres` вне сети compose не
резолвится. Бинарь на хосте (`./service`, `go run ./cmd/service`) тоже не
запускайте: второй экземпляр с тем же `KAFKA_GROUP_ID` делит партиции свечей с
первым и дублирует регистрацию и heartbeat. `go build`, `go vet` и `go test`
запуском не считаются.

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

Компонент `registration` отражает исход регистрации на платформе
(`UNKNOWN` до ответа, `UP` после `REGISTERED`, `DOWN` с `details=reason`
после `REJECTED`). `kafka-producer`/`registration-reader`/
`candle-reader` — отдельные чекеры транспортного уровня Kafka: здоровый
heartbeat не маскирует сломанный приём свечей, у каждого канала свой статус.
Компонент `postgres` проверяет БД запросом `Ping` с таймаутом 2 с: `DOWN` с `details`
`database unavailable` (без текста ошибки) и общий `status` `DEGRADED`, если БД не отвечает.
При старте сервис ждёт БД с паузами между попытками.
`/health` доступен без заголовка `Authorization`.

## Состояние и восстановление

В PostgreSQL хранятся свечи (`candles`), рекомендации (`recommendations`, конверт без
`secretKey`) и состояние серий `run_id` + `ticker` (`strategy_state`). Схему создают
только миграции из `internal/postgres/migrations/`, они применяются при каждом старте.

Свеча обрабатывается так: проверка по `eventId` → решение стратегии → одна транзакция
(свеча, состояние, рекомендация) → публикация → `published_at`. Повторно доставленная
свеча второй рекомендации не создаёт. При старте, до регистрации, сервис восстанавливает
все серии и последний `sequenceNumber`. Подробности и ограничения — в разделе
[«Хранилище состояния»](docs/project-description.md#хранилище-состояния) проектного документа.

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
[«Сброса состояния»](docs/requirements.md#сброс-состояния) и рисков `R-23`, `R-24`).

Сброс состояния: `docker compose down -v` удаляет том `pgdata` целиком; точечный сброс
по `run_id` описан в [«Сбросе состояния»](docs/requirements.md#сброс-состояния).

## Логи

Приём свечей и работа Kafka-клиента логируются структурно через `log/slog`
(JSON). В лог попадают только технические поля (`eventId`, `correlationId`,
`runId`, `ticker`, `sequenceNumber` и т.п.) — ни полный payload события, ни
`secretKey`/пароль Kafka и пароль PostgreSQL в лог не пишутся.

## Тесты

```bash
go test ./...
```

Kafka-зависимые пакеты (`internal/broker`, `internal/registration`,
`internal/candles`) тестируются через fake Producer/Consumer — без
обращения к реальному брокеру.

Интеграционные тесты `internal/postgres` и `internal/ledger` идут на реальном PostgreSQL:
нужна переменная `POSTGRES_TEST_DSN`, без неё они пропускаются (`t.Skip`). Временный
контейнер на порту 55432 не пересекается с БД из compose:

```bash
docker run --rm -d --name vwap-it-pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17-alpine
POSTGRES_TEST_DSN='postgres://postgres:test@127.0.0.1:55432/postgres?sslmode=disable' go test -v -count=1 ./internal/postgres/... ./internal/ledger/...
docker stop vwap-it-pg
```

## Схемы

Диаграммы C4 (источник — JSON-модели, `.svg` рендерится из них и руками не
правится):

- контекст: [c4-context.svg](docs/diagrams/c4-context.svg), модель [c4-context.json](docs/diagrams/c4-context.json);
- компоненты сервиса: [c4-component-service.svg](docs/diagrams/c4-component-service.svg), модель [c4-component-service.json](docs/diagrams/c4-component-service.json).

Пояснения к схемам — раздел «Схемы» в [docs/project-description.md](docs/project-description.md).
Требования и сценарии использования — [docs/requirements.md](docs/requirements.md) и
[docs/use-cases.md](docs/use-cases.md).
