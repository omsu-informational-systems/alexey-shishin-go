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
- Для PostgreSQL учётные данные задаёте сами: `POSTGRES_DB`, `POSTGRES_USER`,
`POSTGRES_PASSWORD`. Compose создаёт БД с этими значениями при первом старте тома
`pgdata`; после смены значений в `.env` существующая БД их не подхватит — нужен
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

В `docker-compose.yaml` у `service` заданы `POSTGRES_HOST=postgres` и
`POSTGRES_PORT=5432`: они перекрывают значения из `.env`, потому что внутри сети
compose БД доступна по имени сервиса и порту контейнера. `POSTGRES_HOST_PORT`
меняет только порт, на котором `postgres` опубликован на `127.0.0.1` хоста (для
`psql` и тестов с хоста); на связь `service` с БД он не влияет.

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
Компонент `postgres` проверяет БД запросом `Ping` с таймаутом 2 с: `UP`, если БД
отвечает, иначе `DOWN` с `details` `database unavailable` (текст ошибки в ответ не
попадает), а общий `status` становится `DEGRADED`. Пока БД недоступна при старте,
сервис ждёт её с паузами между попытками и пишет `postgres unavailable, retrying`,
а `/health` отвечает с `postgres` `DOWN`.
`/health` доступен без заголовка `Authorization`.

## Состояние и восстановление

### Что хранится

В PostgreSQL лежат три таблицы (схема создаётся только миграциями) и служебная
`schema_migrations`:

| Таблица          | Что хранит                                                                                                  |
| ---------------- | ----------------------------------------------------------------------------------------------------------- |
| `candles`        | Обработанные свечи; первичный ключ `source_event_id` — это `eventId` свечи; `disposition` — `DECIDED` или `OBSERVED` |
| `recommendations`| Рекомендации: сохранённый конверт события `envelope` (без `secretKey`), `published_at` пуст, пока рекомендация не опубликована |
| `strategy_state` | Состояние серии `run_id` + `ticker`: окно свечей, позиция, торговая дата, последняя свеча                   |

Миграции — только версионируемые SQL-файлы в `internal/postgres/migrations/` (пары
`up`/`down`), они встроены в бинарь и применяются при каждом старте до регистрации
и приёма свечей. Ошибка миграции останавливает сервис. DDL в другом месте
(в Go-коде, init-скриптах compose) не создаётся.

### Порядок обработки свечи

1. По `eventId` свечи проверяется, обработана ли она. Обработанная свеча, у которой
   рекомендация опубликована или не создавалась, пропускается без пересчёта (в
   журнале `candle already processed`). Если рекомендация сохранена, но не
   опубликована, публикуется сохранённый конверт с теми же `eventId` и
   `recommendationId`.
2. Стратегия считает решение.
3. В одной транзакции записываются свеча, состояние серии и рекомендация с пустым
   `published_at`. Сбой на любом шаге не оставляет в БД ничего.
4. Рекомендация публикуется в `TOPIC_RECOMMENDATION_CREATED`, затем выставляется
   `published_at`.

Устаревшая свеча (старше `RECOMMENDATION_MAX_CANDLE_AGE`) рекомендации не получает:
в БД пишутся свеча со статусом `OBSERVED` и состояние серии. Если БД временно
недоступна, сервис повторяет ту же свечу с паузами между попытками; оффсет не
коммитится до успеха.

При старте, до регистрации на платформе, сервис загружает состояние всех серий и
последний `sequenceNumber` (его отдаёт heartbeat до первой новой свечи). Результат
пишется в журнал строкой `strategy state restored` с полями `series`, `skipped` и
`lastProcessedSequenceNumber`. Счётчики обработанных и опубликованных рекомендаций
считаются заново с запуска процесса. Если `VWAP_*` изменились между запусками,
сервис пишет предупреждение, а окно, большее нового `VWAP_WINDOW`, усекается.

Известные ограничения: если процесс упал между публикацией и `published_at`,
рекомендация уйдёт повторно с теми же `eventId` и `recommendationId`;
неопубликованная рекомендация на устаревшей свече не переотправляется (её
`published_at` остаётся пустым).

### Проверка перезапуска

Подключение к БД:

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

Штатный перезапуск (SIGTERM) посреди прогона:

```bash
docker compose restart service
```

Аварийный перезапуск (SIGKILL):

```bash
docker compose kill -s SIGKILL service
docker compose up -d service
```

После каждого из них в журнале (`docker compose logs -f service`) должна быть строка
`strategy state restored` с `series` больше 0, а `metadata.windowSize` следующей
рекомендации по тикеру должен продолжать прежний счёт, а не начинаться с 1. Свечи,
накопившиеся за время простоя, старше `RECOMMENDATION_MAX_CANDLE_AGE`: они обновят
только окно, рекомендации по ним не публикуются.

SQL-проверки в `psql`:

```sql
select version, dirty from schema_migrations;

select count(*) as candles_total from candles;
select count(*) as recommendations_total from recommendations;

select source_event_id, count(*) from recommendations group by source_event_id having count(*) > 1;

select count(*) as orphans from recommendations r left join candles c using (source_event_id) where c.source_event_id is null;

select count(*) as unpublished from recommendations where published_at is null;

select count(*) as secret_keys from recommendations where envelope -> 'payload' ->> 'secretKey' <> '';

select distinct on (run_id, ticker) run_id, ticker, envelope -> 'payload' -> 'metadata' ->> 'windowSize' as window_size
from recommendations
order by run_id, ticker, created_at desc;
```

Ожидается: `dirty` равно `false`; запрос дублей `source_event_id` не возвращает
строк; `orphans` и `secret_keys` равны 0; `unpublished` равно 0, кроме случаев
из «Известных ограничений» выше.

В демонстрации после `docker compose restart service` и после SIGKILL журнал давал
`strategy state restored` с `series=7`; размер окна продолжил счёт (GAZP 12, 15, 17;
SBER 14, 16, 18). Число свечей и рекомендаций выросло (65 и 60, затем 73 и 68,
затем 84 и 75), а дублей, сирот, неопубликованных и непустых `secretKey` не было.
Прогон шёл вне основной сессии, поэтому все решения были `HOLD`: восстановление
открытой позиции подтверждает интеграционный тест (см. «Тесты»).

### Сброс состояния

Полный сброс — удалить том `pgdata`:

```bash
docker compose down -v
docker compose up -d --build
```

Точечный сброс одного прогона: остановить `service`, чтобы он не записал в БД
состояние из памяти, и удалить строки по `run_id`.

```bash
docker compose stop service
```

В `psql` (подключение — выше):

```sql
begin;
delete from strategy_state where run_id = '<run_id>';
delete from recommendations where run_id = '<run_id>';
delete from candles where run_id = '<run_id>';
commit;
```

Порядок важен: `strategy_state.last_source_event_id` и
`recommendations.source_event_id` ссылаются на `candles`, поэтому `candles`
удаляется последней. Затем:

```bash
docker compose up -d service
```

Сброс нужен, когда прогон с тем же `runId` начинается заново: свеча раньше
последней сохранённой даёт `HOLD` с `dataQuality` `DEGRADED` (правило
`DEGRADED_ORDER`), пока состояние не сброшено.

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

Интеграционные тесты `internal/postgres` и `internal/ledger` идут на реальном
PostgreSQL и требуют переменную `POSTGRES_TEST_DSN`; без неё они пропускаются
(`t.Skip`). На каждый тест создаётся временная БД `vwap_it_<случайный суффикс>` с
теми же миграциями. Временный контейнер на порту 55432 не пересекается с БД из
compose и не запускает сервис:

```bash
docker run --rm -d --name vwap-it-pg -e POSTGRES_PASSWORD=test -p 127.0.0.1:55432:5432 postgres:17-alpine
POSTGRES_TEST_DSN='postgres://postgres:test@127.0.0.1:55432/postgres?sslmode=disable' go test -v -count=1 ./internal/postgres/... ./internal/ledger/...
docker stop vwap-it-pg
```

Тест `internal/ledger/restart_integration_test.go` прогоняет перезапуск на реальной
цепочке обработки: после «перезапуска» состояние восстановлено, повторная доставка
последней свечи не даёт новых публикаций, следующее решение совпадает с
непрерывным прогоном.

## Схемы

Диаграммы C4 (источник — JSON-модели, `.svg` рендерится из них и руками не
правится):

- контекст: [c4-context.svg](docs/diagrams/c4-context.svg), модель [c4-context.json](docs/diagrams/c4-context.json);
- компоненты сервиса: [c4-component-service.svg](docs/diagrams/c4-component-service.svg), модель [c4-component-service.json](docs/diagrams/c4-component-service.json).

Пояснения к схемам — раздел «Схемы» в [docs/project-description.md](docs/project-description.md).
Требования и сценарии использования — [docs/requirements.md](docs/requirements.md) и
[docs/use-cases.md](docs/use-cases.md).
