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

## Схемы

Диаграммы C4 (источник — JSON-модели, `.svg` рендерится из них и руками не
правится):

- контекст: [c4-context.svg](docs/diagrams/c4-context.svg), модель [c4-context.json](docs/diagrams/c4-context.json);
- компоненты сервиса: [c4-component-service.svg](docs/diagrams/c4-component-service.svg), модель [c4-component-service.json](docs/diagrams/c4-component-service.json).

Пояснения к схемам — раздел «Схемы» в [docs/project-description.md](docs/project-description.md).
Требования и сценарии использования — [docs/requirements.md](docs/requirements.md) и
[docs/use-cases.md](docs/use-cases.md).
