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

**Автор:** Шишин Алексей Олегович
  
**Проектный документ:** [docs/project-description.md](docs/project-description.md)
  
**Диаграммы C4:** [контекст](docs/diagrams/c4-context.svg) · [компоненты сервиса](docs/diagrams/c4-component-service.svg)
  
**Трекер задач:** [GitHub Issues](https://github.com/omsu-informational-systems/alexey-shishin-go/issues)

## Требования к окружению

- Go 1.23+ — для сборки без Docker.
- Docker — для сборки и запуска в контейнере.
- Единственная внешняя зависимость — `github.com/segmentio/kafka-go` (pure
Go, без cgo/librdkafka).
- Для подключения к Kafka нужны реальные учётные данные, выданные
преподавателем (см. таблицу переменных ниже) — без них сервис не
запускается (`config.Load()` вернёт ошибку с именем отсутствующей
переменной).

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
| `ACCOUNT_SECRET_KEY`         | Секрет аккаунта для регистрации                                                                   | — (обязательна, секрет)               |
| `ACCOUNT_ID`                 | Идентификатор аккаунта                                                                            | — (обязательна)                       |
| `ACCOUNT_NAME`               | Имя аккаунта                                                                                      | — (обязательна)                       |
| `GROUP_ID`                   | Учебная группа, не путать с `KAFKA_GROUP_ID` | — (обязательна)                       |
| `STRATEGY_ID`                | Идентификатор стратегии                                                                           | — (обязательна)                       |
| `STRATEGY_NAME`              | Имя стратегии                                                                                     | — (обязательна)                       |
| `DESCRIPTION`                | Необязательное описание в запросе регистрации                                                     | \`\` (пусто)                          |


Нераспознанное значение переменной — ошибка на старте с её именем. Недопустимое
сочетание параметров стратегии (например, `VWAP_MIN_CANDLES` больше `VWAP_WINDOW`)
останавливает сервис с сообщением, которое называет параметр.

Пример (имена переменных без секретных значений) — в `.env.example`. Секреты
в Git не хранятся.

## Сборка и запуск без IDE

Сначала подготовьте переменные окружения — без них сервис завершится на старте:

```
cp .env.example .env
```

Заполните значения в `.env`.

Локально:

```
go build ./cmd/service
set -a; . ./.env; set +a
./service
```

В Docker:

```
docker build -t vwap-reversion .
docker run --rm --env-file .env -p 8080:8080 vwap-reversion
```

В Docker Compose:

```bash
docker compose up --build
```

Фоновый режим — `docker compose up --build -d`, логи — `docker compose logs -f service`.

Остановка (graceful shutdown по SIGTERM): `docker stop <container_id>` или `docker compose down`.

## Проверка состояния

```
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
    "candle-reader": {"status": "UP"}
  }
}
```

Компонент `registration` отражает исход регистрации на платформе
(`UNKNOWN` до ответа, `UP` после `REGISTERED`, `DOWN` с `details=reason`
после `REJECTED`). `kafka-producer`/`registration-reader`/
`candle-reader` — отдельные чекеры транспортного уровня Kafka: здоровый
heartbeat не маскирует сломанный приём свечей, у каждого канала свой статус.
`/health` доступен без заголовка `Authorization`.

## Логи

Приём свечей и работа Kafka-клиента логируются структурно через `log/slog`
(JSON). В лог попадают только технические поля (`eventId`, `correlationId`,
`runId`, `ticker`, `sequenceNumber` и т.п.) — ни полный payload события, ни
`secretKey`/пароль Kafka в лог не пишутся.

## Тесты

```
go test ./...
```

Kafka-зависимые пакеты (`internal/broker`, `internal/registration`,
`internal/candles`) тестируются через fake Producer/Consumer — без
обращения к реальному брокеру.

## Схемы

Контекстная и компонентная диаграммы — в `docs/project-description.md`
(раздел "Схемы"), JSON-модели C4 и `.svg` — в `docs/diagrams/`.
