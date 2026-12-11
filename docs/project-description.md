# Проектный документ: vwap-reversion

**Последняя ревизия:** 2026-12-08 (порог возраста свечи 50 с, проверка SemVer версии, проверка исходящей рекомендации, чтение результатов рекомендаций)

## Замысел

`vwap-reversion` — сервис торговой стратегии, который подключается к учебной
платформе `omsu.7bits.it`, получает рыночные данные и публикует торговые
рекомендации. 

- В рамках Задания 1 реализован каркас сервиса и эндпоинт проверки состояния `GET /health`. 
- В рамках Задания 2 (`semester-1-broker`)
реализована Kafka-интеграция: регистрация сервиса на платформе
(`account.registration.request/result`), периодический heartbeat
(`account.service.heartbeat`) и приём рыночных свечей
(`market.candle.closed`). 
- В рамках Задания 3 (`semester-1-hold`) описаны сценарии использования
([use-cases.md](use-cases.md)) и требования, связанные с задачами трекера
([requirements.md](requirements.md)); сервис на каждую корректную свечу не
старше порога возраста (по умолчанию 50 с) публикует рекомендацию `HOLD`
(`strategy.recommendation.created`), устаревшие свечи пропускает без публикации,
а свечу проверяет до обработки.
- В рамках Задания 4 (`semester-1-strategy`) вместо заглушки `HOLD` работает
стратегия возврата к VWAP (`internal/processing/internal/strategy/vwap`): окно свечей в памяти на
каждую пару `runId` + тикер, прогрев, сигналы `BUY`/`SELL`/`HOLD` с `confidence`,
`reason` и `metadata`, закрытие внутридневной позиции правилом стратегии.
- В рамках Задания 5 (`semester-1-persistence`) состояние вынесено в PostgreSQL:
схема создаётся миграциями при старте, свеча, рекомендация и состояние серии
записываются в одной транзакции до публикации, повторная доставка свечи
дедуплицируется по `eventId`, а после перезапуска окно, позиция и последний
`sequenceNumber` восстанавливаются до регистрации (раздел «Хранилище состояния»).
- 2026-12-07, сверх нумерованных заданий: `SERVICE_VERSION` проверяется как строгий
SemVer 2.0.0, исходящая рекомендация проходит проверку формата до публикации, а
результаты рекомендаций (`strategy.recommendation.result`) читаются для журнала
(допущения и открытые вопросы, пункты 3, 24 и 25).

## Стратегия

**Решено в Задании 4.** Алгоритм — возврат к VWAP (volume-weighted average price):
пакет `internal/processing/internal/strategy/vwap`, тип `Reversion`, ещё одна реализация интерфейса
`strategy.Strategy`; обработчик свечей не менялся. Выбрана нишевая идея (не
momentum), чтобы не пересекаться со стратегиями одногруппников.

**Расчёт.** Для каждой пары `runId` + тикер сервис хранит в памяти окно последних
`N` свечей текущей торговой даты. Типичная цена свечи `tp = (high + low + close) / 3`;
скользящий `VWAP = Σ(tp · volume) / Σ(volume)` по окну, текущая свеча входит в окно;
отклонение `d = (close − VWAP) / VWAP`. Цена заметно ниже VWAP (`d ≤ −E`) — покупка в
расчёте на возврат вверх, заметно выше (`d ≥ +E`) — продажа. Позиция закрывается,
когда отклонение возвращается внутрь порога выхода `X`, либо правилом закрытия дня.
Решение по свече зависит только от неё и предыдущих свечей той же пары: будущих
данных, времени и случайных чисел в расчёте нет, поэтому одинаковая последовательность
свечей даёт одинаковые решения.

**Параметры.** Задаются переменными окружения, проверяются при старте; недопустимое
сочетание останавливает сервис с сообщением, которое называет параметр.

| Параметр | Переменная | По умолчанию | Смысл |
|---|---|---|---|
| `N` | `VWAP_WINDOW` | `30` | ёмкость окна, не меньше 2 |
| `M` | `VWAP_MIN_CANDLES` | `10` | минимум свечей текущей даты для расчёта, от 2 до `N` |
| `E` | `VWAP_ENTRY_DEVIATION` | `0.002` | порог входа, доля отклонения от VWAP (0,2 %), больше 0 |
| `X` | `VWAP_EXIT_DEVIATION` | `0.0005` | порог выхода, от 0 до `E` (не включая) |
| лоты входа | `VWAP_ENTRY_LOTS` | `1` | `suggestedQuantity` для `BUY`/`SELL` при входе, не меньше 1 |
| шорт | `VWAP_ALLOW_SHORT` | `true` | `SELL` без позиции открывает короткую позицию; при `false` `SELL` только закрывает длинную |

Значения по умолчанию — инженерные допущения для минутных свечей, бэктестом не
подобраны; `timeframe` и инструменты запуска преподавателя заранее неизвестны.
Минимум свечей для расчёта — `M` свечей текущей торговой даты: пока их меньше, сервис
в прогреве.

**Окно и торговая дата.** Состояние хранится отдельно для каждой пары `runId` + тикер.
На новой `tradingDate` окно и прогрев начинаются заново. `tradingDate` берётся из
свечи; если её нет или она не разбирается, выводится из `candleTime` по московскому
времени (фиксированный UTC+3: в runtime-образе нет `tzdata`). Свечи не отбрасываются по
дню недели: выходная `tradingDate` обрабатывается как обычная, а во внутридневных
показателях ничего не переносится на следующую дату. В окно входят свечи всех фаз
сессии. Одинаковый `sequenceNumber` у разных тикеров — один срез, не дубль; разрыв
номера сам по себе `DEGRADED` не вызывает (потерю нельзя отличить от отсутствия свечи
у источника).

**Порядок решения на свече.** Первое сработавшее правило определяет результат; имя
правила попадает в `metadata.rule`.

| Шаг | Условие | Результат |
|---|---|---|
| 1 | Цена не число, не положительна, `high < low` или `volume < 0` | `HOLD`, `dataQuality = DEGRADED`, `confidence = 0`, состояние не меняется (`DEGRADED_INPUT`) |
| 2 | Дата свечи раньше текущей даты серии (`DEGRADED_STALE_DATE`) или `candleTime` раньше последней свечи серии (`DEGRADED_ORDER`) | `HOLD`, `DEGRADED`, состояние не меняется. Тот же `candleTime`, что у последней свечи, — повторная доставка: возвращается прежнее решение, позиция не меняется второй раз |
| 3 | Позиция открыта и фаза `FLATTEN` (`EXIT_FLATTEN`) или `OUTSIDE_MAIN_SESSION` (`EXIT_OUTSIDE_SESSION`), либо позиция открыта в более раннюю торговую дату (`EXIT_DATE_ROLLOVER`) | Закрытие: `SELL` для длинной, `BUY` для короткой позиции, `suggestedQuantity` равно лотам позиции, `confidence = 1`, `metadata.positionEffect = CLOSE`, `metadata.targetPosition = 0`. Правило выше прогрева |
| 4 | `isWarmup = true` или в окне меньше `M` свечей (`WARMUP`) | `HOLD`, `confidence = 0`, `metadata.warmup = true`, `windowSize`, `minCandles`; в `reason` — «k из M» |
| 5 | Суммарный объём окна равен нулю (`ZERO_VOLUME`) | `HOLD`, `confidence = 0` |
| 6 | Позиция открыта: отклонение вернулось внутрь порога выхода (длинная: `d ≥ −X`, короткая: `d ≤ +X`) (`EXIT_REVERSION`) | Закрытие, как в шаге 3, `confidence` растёт с глубиной возврата. Иначе `HOLD` (`HOLD_POSITION`) |
| 7 | Позиции нет, фаза не `MAIN_SESSION` и не `MAIN_SESSION_WARMUP` (`ENTRY_BLOCKED_PHASE`) | `HOLD`: в `FLATTEN` и `OUTSIDE_MAIN_SESSION`, а также при пустой или неизвестной фазе новая позиция не открывается |
| 8 | Позиции нет: `d ≤ −E` (`ENTRY_BUY`) | `BUY`, `suggestedQuantity = VWAP_ENTRY_LOTS` |
| 9 | Позиции нет: `d ≥ +E` (`ENTRY_SELL`); при `VWAP_ALLOW_SHORT = false` — `SHORT_DISABLED` | `SELL`, `suggestedQuantity = VWAP_ENTRY_LOTS`; при запрете шорта `HOLD` |
| 10 | Иначе (`NO_SIGNAL`) | `HOLD`, `confidence = 0` |

Наращивания позиции повторным сигналом и разворота нет: один вход на позицию, до
закрытия новые не открываются.

**`confidence`, `reason`, `metadata`.** `confidence` всегда конечно и лежит в
диапазоне от 0 до 1; `HOLD` всегда с нулём (для прогрева этого требует платформа).
Вход: `|d| / (2 · E)` с ограничением до 1 (на пороге 0,5, множитель 2 — именованная
константа `entryConfidenceMultiplier`). Выход по возврату: `1 − a / E`, где `a` — глубина
оставшегося отклонения в сторону входа (`−d` для длинной, `+d` для короткой), с
ограничением до диапазона. Принудительное закрытие — 1. `reason` — русский текст с
числами: `close`, `vwap`, отклонение, порог, фаза, дата. `metadata` всегда содержит
`strategy`, `rule`, `warmup`, `windowSize`, `minCandles`, `windowCapacity`,
`windowFrom` (время первой свечи окна: после перезапуска посреди дня виден «якорь»
VWAP), `tradingDate`, `sessionPhase`, `candleTime`, `position` и `positionAfter`
(лоты со знаком до и после решения); при расчёте — ещё `vwap`, `close`, `deviation`,
`entryThreshold`, `exitThreshold`. Ключи `positionEffect` и `targetPosition` есть
только в закрывающих решениях: платформа определяет только значение `CLOSE`.

**Закрытие торгового дня — правило стратегии**, а не ограничение портфеля. Штатно
позиция закрывается на свече фазы `FLATTEN`. Если свечи `FLATTEN` по тикеру не было,
закрытие выполняется в `OUTSIDE_MAIN_SESSION` или на первой свече новой торговой
даты, до любых входов на ней. Закрывать можно в любой фазе, запрет фаз относится
только к открытию.

**Позиция — намерение стратегии.** Результаты `strategy.recommendation.result` сервис
читает, но только для журнала и счётчиков: они приходят позже окна и не на каждую
рекомендацию, поэтому позиция в лотах ведётся по собственным опубликованным решениям,
исполнение считается полным.
Расхождение с портфелем безопасно: если позиции нет или направление не совпадает,
платформа пропускает закрывающую операцию (глава `recommendation-event`).

**Устаревшие свечи.** `FreshnessGuard` не публикует рекомендацию на свечу старше
порога возраста, но передаёт её в `ledger.StaleRecorder`: тот вызывает
`Reversion.Observe` и записывает свечу (`OBSERVED`) вместе с состоянием серии. Окно и
VWAP обновляются по каждой корректной свече, позиция и решения не затрагиваются. Иначе
при отставании группы окно получало бы дыры, а результат зависел бы от часов хоста.

**Контракт решения.** `strategy.ContractGuard` проверяет решение стратегии до сборки
рекомендации: допустимый `signal`, конечный `confidence` в диапазоне от 0 до 1,
`HOLD` без лотов, `BUY`/`SELL` минимум с одним лотом, `dataQuality` из `OK`/`DEGRADED`,
непустой `reason`, конечные числа в `metadata`, `CLOSE` только вместе с
`targetPosition = 0` и не для `HOLD`; panic внутри стратегии перехватывается. Негодное
решение заменяется на `HOLD` с `DEGRADED` и записью в журнал.

**Состояние переживает перезапуск.** После каждой обработанной свечи состояние её
серии (`runId` + тикер) пишется в таблицу `strategy_state`, а при старте загружается
обратно до регистрации: окно (бары с `candleTime`, типичной ценой, `close` и `volume`),
`tradingDate`, `lastCandleTime`, позиция, `positionDate` и `memo` — решение по последней
свече, из-за которого повтор той же свечи возвращает прежнее решение. Формат версионный
(сейчас 1): запись другой стратегии, неизвестной версии или не разбирающаяся пропускается
с предупреждением, и серия начинается заново. Параметры `VWAP_*` берутся из окружения;
сохранённые нужны только для предупреждения при расхождении, а меньший `VWAP_WINDOW`
усекает окно. Что именно лежит в БД и как идёт обработка — в разделе
[«Хранилище состояния»](#хранилище-состояния).

**Ограничения.** После сброса состояния открытая на платформе позиция стратегией не
закрывается (R-15). Стоп-лосса, тейк-профита и размера позиции по риск-бюджету нет: в
трендовый день убыток растёт до закрытия дня.

## Хранилище состояния

Состояние сервиса хранит PostgreSQL 17. Схему создают четыре миграции в
`internal/processing/internal/postgres/migrations/` (пары `up`/`down`, встроены в бинарь): `000001` —
`candles`, `000002` — `recommendations`, `000003` — `strategy_state`, `000004` — индекс
`candles (processed_at desc)`. Служебную таблицу `schema_migrations` (`version`, `dirty`)
ведёт `golang-migrate`.

| Таблица | Ключ | Что хранит | Ограничения |
|---|---|---|---|
| `candles` | `source_event_id` (`eventId` свечи) | факт обработки свечи: `correlation_id`, `occurred_at`, `run_id`, `ticker`, `sequence_number`, `candle_time`, `trading_date`, `session_phase`, `payload` (jsonb), `disposition`, `processed_at` | `disposition` — `DECIDED` или `OBSERVED`; индексы по `(run_id, ticker, candle_time)` и по `processed_at` (по убыванию) |
| `recommendations` | `recommendation_id` | `event_id`, `source_event_id`, `run_id`, `ticker`, `sequence_number`, `signal`, `confidence`, `suggested_quantity`, `data_quality`, `reason`, `envelope` (jsonb, конверт без `secretKey`), `created_at`, `published_at` (`NULL` — не опубликована) | `event_id` и `source_event_id` уникальны; `source_event_id` — внешний ключ на `candles`; `signal` — `BUY`, `SELL` или `HOLD` |
| `strategy_state` | `(run_id, ticker)` | `strategy`, `state` (jsonb), `last_sequence_number`, `last_source_event_id`, `updated_at` | `last_source_event_id` — внешний ключ на `candles` |
| `schema_migrations` | — | версия схемы и признак `dirty` | создаёт и ведёт `golang-migrate` |

Ограничения на `(run_id, ticker, sequence_number)` нет: повторный прогон того же `runId`
допустим (R-16). Цены свечи остаются внутри `payload`. `secretKey`, счётчики
`processedCandles` и `publishedRecommendations` в БД не хранятся.

**Порядок обработки свечи.** Цепочка обработчиков: `Stats`, затем
`ledger.RetryingHandler` над `strategy.FreshnessGuard`, затем `LogHandler`. Для свежей
свечи `strategy.Handler` с `ledger.Journal` идёт по шагам `Prior → Advance → Record(tx) →
Produce → MarkPublished`:

| Шаг | Что делает | Если не удалось |
|---|---|---|
| `Prior` | ищет `eventId` свечи в `candles`: не найден — продолжает; `OBSERVED` или опубликованная рекомендация — пропуск с записью «candle already processed»; неопубликованная — публикует сохранённую рекомендацию (те же `eventId`, `recommendationId`, `occurredAt`, `processingTimeMs`; конверт и `secretKey` из `account.Identity` собирает `messaging.RecommendationPublisher`) и переходит к `MarkPublished` | ошибка возвращается обработчику |
| `Advance` | стратегия считает решение (через `ContractGuard`), `Handler` собирает доменную `Recommendation` (без `secretKey`) | — |
| `Record` | одна транзакция: строка `candles` (`DECIDED`), строка `recommendations` (`published_at IS NULL`, конверт без `secretKey`), upsert `strategy_state` | `Produce` не вызывается; серия забывается и перед следующей свечой этой серии загружается из БД |
| `Produce` | публикует рекомендацию в `strategy.recommendation.created` | рекомендация остаётся неопубликованной (R-23) |
| `MarkPublished` | выставляет `published_at` | предупреждение, обработка успешна (R-24) |

Шаги `Record`, `Produce` и `MarkPublished` идут под контекстом, который SIGTERM не
отменяет, с таймаутом 8 с. Устаревшая свеча идёт другим путём: `StaleRecorder` ищет
`eventId` (найден — пропуск), вызывает `Observe` и в одной транзакции пишет `candles`
(`OBSERVED`) и `strategy_state`; неопубликованная рекомендация на устаревшей свече не
переотправляется (R-23). Временная ошибка БД на любом шаге повторяет ту же свечу
(`RetryingHandler`, пауза от 0,2 до 5 с), позиция чтения до успеха не фиксируется.

**Старт.** HTTP-сервер поднимается первым, чтобы `GET /health` отвечал, пока идёт
подготовка. Затем: ожидание БД (проверка с паузой от 0,5 до 5 с, `postgres` в `/health` —
`DOWN`), миграции, `ledger.Restorer` загружает все строки `strategy_state` и последний
`sequenceNumber` (запись «strategy state restored»), и только после этого запускается
регистрация, heartbeat, чтение свечей и результатов рекомендаций. Неверный пароль или отсутствие базы, ошибка
миграции завершают сервис сразу. Порядок остановки: HTTP-сервер, фоновые задачи (до 10 с),
читатели Kafka, producer, пул БД; в compose `stop_grace_period: 30s`.

Сброс состояния описан в [requirements.md](requirements.md#сброс-состояния).


## Проблема, цели, задачи

**Проблема.** Нужен учебный сервис, который по рыночным данным формирует
простую, объяснимую торговую рекомендацию и может быть подключён к
преподавательской платформе как независимый участник.

**Цели.**

- Спроектировать и выпустить рабочий каркас серверного приложения, готовый к
расширению под Kafka-интеграцию без переписывания слоёв (Задание 1).
- Обеспечить наблюдаемость через единый эндпоинт проверки состояния
(Задание 1).
- Подключить сервис к Kafka-инфраструктуре платформы и обеспечить его
видимость как независимого участника: регистрация, heartbeat, приём
рыночных данных (Задание 2).
- Зафиксировать архитектуру и план работ на схемах и в трекере задач до
реализации самой торговой логики (Задание 2).
- Описать ключевые сценарии использования, вывести из них требования,
ограничения, допущения и риски, связать их с задачами трекера и ответить на
каждую корректную свечу не старше порога возраста рекомендацией `HOLD`, а на
устаревшую не отвечать (Задание 3).
- Реализовать выбранный торговый алгоритм (возврат к VWAP): окно свечей в памяти
на каждую пару `runId` + тикер, сигналы `BUY`/`SELL`/`HOLD` с объяснимыми
`confidence`, `reason` и `metadata`, закрытие внутридневной позиции (Задание 4).
- Сохранить состояние в PostgreSQL и после перезапуска продолжить работу с того же
места, не обрабатывая свечу дважды (Задание 5).

**Задачи.**

- Зафиксировать границы, роли и инструменты проекта в этом документе
(Задание 1).
- Реализовать `GET /health` без авторизации с форматом ответа по заданию
(Задание 1).
- Обеспечить сборку и запуск без среды разработки (CLI + Docker) (Задание 1).
- Обеспечить корректное завершение процесса по сигналу (graceful shutdown)
(Задание 1).
- Создать контекстную и компонентную схемы решения, хранить рядом с этим
документом — `docs/diagrams` (Задание 2).
- Создать проект в системе управления задачами с задачами на
Kafka-подключение, регистрацию, приём свечей, публикацию `HOLD` и
реализацию стратегии; ссылка — в README (Задание 2).
- Подключить Kafka-клиент, вынести адрес брокера, топики и `group.id` в
конфигурацию (Задание 2).
- Реализовать модели сообщений платформы (`Envelope` + 4 payload-модели) с
полем `schemaVersion` (Задание 2).
- Реализовать регистрацию сервиса (`account.registration.request/result`)
со стабильными идентификаторами и периодический heartbeat (Задание 2).
- Реализовать приём `market.candle.closed` со структурными логами и
устойчивостью к временному обрыву брокера (Задание 2).
- Описать пять сценариев использования в `docs/use-cases.md` и требования в
`docs/requirements.md`, актуализировать состояние задач в трекере (Задание 3).
- Проверять обёртку и обязательные поля свечи до обработки; некорректное
сообщение пропускать, не останавливая получателя (Задание 3).
- Публиковать на каждую корректную свечу не старше порога возраста одну
рекомендацию `HOLD` в `strategy.recommendation.created` со связью с исходной
свечой и стабильными идентификаторами при повторной доставке; покрыть
преобразование автотестом и примером сообщения (Задание 3).
- Пропускать без публикации свечи старше порога возраста
(`RECOMMENDATION_MAX_CANDLE_AGE`, по умолчанию 50 с), чтобы накопленные свечи не
задерживали ответы на текущие; пропуск писать в журнал (Задание 3).
- Зафиксировать стратегию, её параметры и минимум свечей для расчёта; вынести
параметры в конфигурацию (`VWAP_*`) (Задание 4).
- Хранить независимое окно последних `N` свечей для каждой пары `runId` + тикер
и отдельное состояние для каждой торговой даты; до накопления истории возвращать
`HOLD` с признаком прогрева (Задание 4).
- Считать сигнал только по текущей и предыдущим свечам; не открывать новые позиции
в фазах `FLATTEN` и `OUTSIDE_MAIN_SESSION`; закрывать внутридневную позицию
рекомендацией с `metadata.positionEffect = CLOSE` и `metadata.targetPosition = 0`
(Задание 4).
- Покрыть сигналы `BUY`, `SELL`, `HOLD`, прогрев и ветви закрытия дня модульными
тестами (Задание 4).
- Поднять PostgreSQL в `docker-compose.yaml`, описать схему версионируемыми миграциями,
записывать свечу, рекомендацию и состояние серии в одной транзакции до публикации,
дедуплицировать повторную доставку по `eventId` и восстанавливать состояние при
старте до регистрации (Задание 5).

**Ожидаемый результат.** В Git-репозитории лежат этот проектный документ,
исходный код сервиса, `Dockerfile` и `README.md` с командами сборки и
запуска; сервис собирается одной командой без среды разработки.
`GET /health` отвечает по формату задания и агрегирует статус
Kafka-подсистем. Сервис регистрируется на платформе `omsu.7bits.it`
стабильными идентификаторами, публикует heartbeat и устойчиво читает поток
`market.candle.closed`, логируя его структурно; контекстная и компонентная
схемы решения и план работ в трекере задач лежат рядом с кодом. Сервис
отвечает на каждую корректную свечу не старше порога возраста одной
рекомендацией (`strategy.recommendation.created`) стратегии возврата к VWAP:
`BUY`, `SELL` или `HOLD` с заполненными `confidence`, `reason` и `metadata`; на
устаревшую не отвечает; сценарии использования описаны в
[use-cases.md](use-cases.md), требования с привязкой к задачам трекера — в
[requirements.md](requirements.md).

## Границы

**Входит в сервис:**

- HTTP-сервер и слой конфигурации (`internal/platform/httpserver`, `internal/config`).
- Подсистема проверки состояния (`internal/platform/health`) и её расширяемый интерфейс
`Checker`, теперь используемый пятью реализациями: `registration`
(`internal/identity/internal/registration`), `kafka-producer`/`registration-reader`/
`candle-reader` (`internal/platform/broker`) и `postgres` (`internal/processing/internal/postgres`).
- Kafka-клиент (`internal/platform/broker`): SASL_SSL/SCRAM-SHA-256,
producer/consumer с ручным commit, собственный тип `broker.Message` (kafka-go
не протекает в доменные пакеты); retry+backoff на транзиентных ошибках
(`internal/platform/retry`).
- Обёртка-конверт `Envelope` и `EnvelopeFactory` (часы и источник id внедряются) в `internal/platform/events`;
модели payload лежат в закрытой части своих модулей: `candleevents` (`internal/market/internal`),
`recommendationevents` (`internal/processing/internal`), `registrationevents` и `heartbeatevents`
(`internal/identity/internal`). Для JSON-тегов это wire-контракт платформы.
- Идентичность студента/стратегии/сервиса (`internal/identity/internal/account`, публичный контракт — `internal/identity`).
- Регистрация сервиса на платформе (`internal/identity/internal/registration`).
- Heartbeat (`internal/identity/internal/heartbeat`): счётчики берёт через узкие интерфейсы
`candleCounters`/`recommendationCounter`, объявленные на своей стороне.
- Приём рыночных свечей `market.candle.closed` (`internal/market/internal/candles`): цикл
чтения получает `Delivery` через порт `Source`; обёртку, `eventType` и обязательные
поля свечи проверяет адаптер `internal/market/internal/messaging` (некорректное сообщение
пропускается с предупреждением и commit, битый JSON — ошибка без commit), затем цикл вызывает цепочку
`candles.Handler` (`Stats` — счётчики, `ledger.RetryingHandler` — повтор той же свечи
при временной ошибке БД, `strategy.FreshnessGuard` над `strategy.Handler` —
рекомендация, `LogHandler` — структурный лог); commit —
после успеха всех обработчиков, в том числе после пропуска устаревшей свечи.
Новые обработчики подключаются без правки потребителя.
- Рекомендация (`internal/processing/internal/strategy`): интерфейс `Strategy`, объявленный
на стороне потребителя, базовая реализация `HoldStrategy` (всегда `HOLD`, `confidence`
0, `suggestedQuantity` 0) и `Handler`, который строит доменную
`Recommendation` и публикует её синхронно через порт `RecommendationPublisher`
(конверт `strategy.recommendation.created` собирает `internal/processing/internal/messaging`), по одному на
свечу; `eventId` и `recommendationId` выводятся детерминированно из `eventId`
свечи и идентичности сервиса, поэтому при повторной доставке они не меняются.
`FreshnessGuard` оборачивает `Handler`: возраст свечи — разница между текущим
временем и `occurredAt` обёртки; свеча строго старше порога
(`RECOMMENDATION_MAX_CANDLE_AGE`, по умолчанию 50 с, `0` отключает проверку) не
доходит до `Handler`, сервис пишет предупреждение «stale candle, recommendation
skipped» с `candleAgeMs` и `maxCandleAgeMs`, а позиция чтения фиксируется.
Счётчик `publishedRecommendations` в heartbeat считает только реально
опубликованные рекомендации. Перед `Produce` издатель (`internal/processing/internal/messaging`) проверяет
формат конверта и payload (FR-37); отказ — ошибка «recommendation publish failed», без
повторов и без `MarkPublished` (R-29). Необязательный `Journal` (в сборке — `ledger.Journal`)
добавляет проверку дубля до стратегии и запись до публикации (раздел «Хранилище
состояния»); без него поведение прежнее.
- Стратегия возврата к VWAP (`internal/processing/internal/strategy/vwap`): тип `Reversion`
реализует `strategy.Strategy`; решение проверяет `strategy.ContractGuard`; в
`cmd/service` вместо `HoldStrategy` подставляется `Reversion` в обёртке
`ContractGuard`, а в `FreshnessGuard.OnStale` стоит `ledger.StaleRecorder` над тем же
`Reversion`. `Reversion` отдаёт и принимает состояние серии (`Snapshot`, `Restore`,
`Forget`). Подробности — в разделе «Стратегия».
- Чтение результатов рекомендаций (`internal/processing/internal/recommendationresult`): отдельный
bounded context, только stdlib, `account`, `clock` и `retry`. Порт `Source`/`Delivery`
реализует адаптер `internal/processing/internal/messaging` (обёртку, `eventType` и payload разбирает он),
`Consumer` оставляет результаты со своими `accountId` и `strategyId`, считает
`accepted`/`notAccepted` в памяти и пишет INFO «recommendation result received»;
чужие и неразобранные сообщения пропускает с commit без записи, неразобранные
дополнительно считает в `Skipped` (`Tally()`). Состояние стратегии и БД
результаты не затрагивают; в `/health` компонента нет (пункт 25 допущений).
- Хранилище (`internal/processing/internal/postgres`): пул `pgx`, ожидание готовности БД, встроенные
миграции `golang-migrate`, `Store` с транзакциями и классификацией временных ошибок,
компонент `postgres` в `/health`.
- Журнал обработки и восстановление (`internal/processing/internal/ledger`): `Journal`, `StaleRecorder`,
`SeriesSync`, `Restorer`, `RetryingHandler`; типы порта и узкие интерфейсы хранилища
объявлены здесь, `internal/processing/internal/postgres` их реализует.
- Сценарий запуска (`internal/app`): регистрация, затем heartbeat и приём
свечей только после `REGISTERED`; при `REJECTED` ничего не стартует. Регистрации
предшествуют ожидание БД, миграции и восстановление состояния (`cmd/service`).
- Внутренние границы: сервис разбит на модули-фасады `internal/identity`, `internal/market`,
`internal/processing` и общую инфраструктуру `internal/platform` (подробности — в разделе
«Структура модулей»); домен свечи `internal/market/internal/market` (`Candle`, `CandleClosed`,
`SessionPhase`, `TradingDate`, `SeriesKey`; только stdlib), транспортные адаптеры
`internal/<модуль>/internal/messaging` (источник свечей, источник и издатель регистрации, издатель
рекомендаций с проверкой формата, источник результатов рекомендаций; импортируются только из
`module.go` своего модуля), часы `internal/platform/clock` (`Clock`,
`System`, `Fake`) и `internal/platform/ids` (UUIDv4), запуск и остановка `internal/lifecycle`,
fitness-тесты направления импортов `internal/archtest`. Подробности и правила — в
разделе «Компоненты» и на схеме компонентов.
- Процесс сборки, контейнеризация, конфигурация через переменные окружения.

**Не входит в сервис (сейчас):**

- Фоновая досылка неопубликованных рекомендаций (outbox-relay), очистка таблиц,
вытеснение серий, бэкапы БД (R-22, R-23, R-27).
- Стоп-лосс, тейк-профит, размер позиции по риск-бюджету, подбор параметров
бэктестом.
- Применение `strategy.recommendation.result` к позиции, сверка с портфелем и
сохранение результатов в БД (результаты читаются только для журнала), буферизация
входящих свечей и дедупликация по `candleTime`: опоздавшая свеча или повтор `candleTime`
под новым `eventId` получает `HOLD` с `DEGRADED`, но не ждёт предыдущих. По `eventId`
свечи дедупликация есть.
- Любой auth-middleware — в проекте его пока нет; правило на будущее:
`/health` обязан оставаться исключённым из авторизации (зафиксировано в
`internal/platform/httpserver/server.go`, функция
`registerRoutesExemptFromFutureAuthMiddleware`).
- Пользовательский интерфейс.

**Что контролирует сервис:** собственный процесс, HTTP-порт, формат ответа
`/health`, конфигурацию через env, схему своей БД (миграции). Не контролирует: учётные данные платформы
`omsu.7bits.it`, расписание и состав учебных заданий.

**Внешние системы (на уровне проекта):**

- Преподавательская платформа `omsu.7bits.it` — единственная внешняя
система по текущим границам проекта (пустой список прочих внешних систем —
явное допущение, не недосмотр). Два интерфейса: HTTP API заданий
(`GET /api/public/practice-assignments`, Basic Auth) и Kafka
(SASL_SSL/SCRAM-SHA-256: `account.registration.*`,
`account.service.heartbeat`, `market.candle.closed`,
`strategy.recommendation.*`).
- PostgreSQL — собственное хранилище сервиса: поднимается рядом в compose, схемой
  владеет сервис (миграции), поэтому в этот список не входит; обмен с ним описан в
  таблице ниже.

## Внешние системы: входы/выходы (детально)


| Система                                                 | Направление          | Протокол                                                             | Данные                                                                                                                                                                                  | Аутентификация                    | Статус                                                |
| ------------------------------------------------------- | -------------------- | -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- | ----------------------------------------------------- |
| Клиент `/health` (любой, включая платформу-оркестратор) | вход                 | HTTP/JSON                                                            | запрос без тела                                                                                                                                                                         | без авторизации (явно по заданию) | реализовано                                           |
| `omsu.7bits.it` (задания)                               | вход (ручное чтение) | HTTPS/JSON                                                           | текст задания                                                                                                                                                                           | логин/пароль, в `.env`            | вне кода сервиса                                      |
| `omsu.7bits.it` (регистрация)                           | выход → вход         | Kafka `account.registration.request` → `account.registration.result` | `secretKey, accountId, accountName, groupId, strategyId, strategyName, serviceName, description?` → `status (REGISTERED/REJECTED), reason`                                              | SASL\_SSL/SCRAM-SHA-256           | реализовано                                           |
| `omsu.7bits.it` (heartbeat)                             | выход                | Kafka `account.service.heartbeat`, \~5 с                             | `secretKey, accountId, groupId, strategyId, serviceName, instanceId, status, startedAt, sentAt, processedCandles, publishedRecommendations, lastProcessedSequenceNumber, metadata`      | SASL\_SSL/SCRAM-SHA-256           | реализовано                                           |
| `omsu.7bits.it` (свечи)                                 | вход                 | Kafka `market.candle.closed`                                         | `runId, groupId, instrument{ticker, figi, currency, lotSize}, timeframe, sequenceNumber, candleTime, tradingDate, sessionPhase, open/high/low/close (decimal-строки), volume, isWarmup` | SASL\_SSL/SCRAM-SHA-256           | реализовано (проверка полей, приём и структурный лог) |
| `omsu.7bits.it` (рекомендации)                          | выход                | Kafka `strategy.recommendation.created`                              | `recommendationId, sourceEventId, runId, sequenceNumber, instrument, secretKey, strategyId, accountId, groupId, signal, confidence, suggestedQuantity, dataQuality, reason, processingTimeMs, metadata` | SASL\_SSL/SCRAM-SHA-256           | реализовано (Задания 3 и 4): одна рекомендация (`BUY`/`SELL`/`HOLD`) на свечу не старше порога возраста; устаревшие свечи без публикации, но они обновляют окно стратегии; с Задания 5 рекомендация сначала записывается в БД (раздел «Хранилище состояния») |
| `omsu.7bits.it` (результаты рекомендаций)               | вход                 | Kafka `strategy.recommendation.result`, группа `<KAFKA_GROUP_ID>.recommendation-results`, с конца темы, commit пакетом раз в 2 с | `recommendationId, sourceEventId, runId, accountId, strategyId, instrument, sequenceNumber, recommendationStatus, statusReason, accountSignal, accountExecution?` (остальные поля payload сервис не использует) | SASL\_SSL/SCRAM-SHA-256 | реализовано (2026-12-07): свои результаты в журнал и счётчики в памяти, состояние не меняется; тема общая для всех студентов (около 152 877 сообщений на замере 2026-12-07) |
| PostgreSQL (`postgres:17-alpine`)                       | выход и вход         | SQL/TCP (`pgx` v5)                                                   | запись: свеча (`payload`), рекомендация (`envelope` без `secretKey`), состояние серии; чтение: поиск свечи по `eventId`, состояния серий и последний `sequence_number` при старте; `Ping` для `/health` | `POSTGRES_USER`/`POSTGRES_PASSWORD` из окружения | реализовано (Задание 5) |


Контракт событий Kafka задокументирован в `internal/platform/events` (обёртка
`Envelope`) и пакетах payload-моделей `candleevents`, `recommendationevents`, `registrationevents`,
`heartbeatevents` в закрытых частях модулей; закрывает открытый вопрос №2 из Задания 1.

## Компоненты


| Компонент                                              | Назначение                                   | Зона ответственности                                                                                                   | Статус                                                                                                 |
| ------------------------------------------------------ | -------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| HTTP-сервер (`internal/platform/httpserver`)                    | Приём HTTP-запросов, роутинг, таймауты       | Регистрация маршрутов, graceful shutdown                                                                               | реализован                                                                                             |
| Health-подсистема (`internal/platform/health`)                  | Агрегация статуса сервиса и его зависимостей | Интерфейс `Checker`, правило агрегации статуса                                                                         | реализован, 5 checker'ов (`registration`, `kafka-producer`, `registration-reader`, `candle-reader`, `postgres`) |
| Конфигурация (`internal/config`)                       | Чтение параметров среды                      | `PORT`, `SERVICE_NAME`, `SERVICE_VERSION` (строгий SemVer 2.0.0 без `v`, иначе отказ на старте), Kafka- и account-переменные, `TOPIC_RECOMMENDATION_CREATED`, `TOPIC_RECOMMENDATION_RESULT`, `RECOMMENDATION_MAX_CANDLE_AGE`, `VWAP_*`, `POSTGRES_*` | реализован, `Load() (Config, error)` без `os.Exit` внутри                                              |
| Event Envelope / Models (`internal/platform/events` и пакеты `*events` модулей) | Общий конверт события; payload-модели в закрытых частях модулей | `Envelope` и `EnvelopeFactory` с внедряемыми часами и источником id (`platform/events`), пакеты `candleevents` (market), `recommendationevents` (processing), `registrationevents`, `heartbeatevents` (identity), decimal-поля свечи как строки | реализован                                                                                             |
| Kafka Connector (`internal/platform/broker`)                    | Транспорт к `omsu.7bits.it:9094`             | `kafka.Dialer`/`kafka.Transport` с SASL SCRAM-SHA-256, producer/consumer с ручным commit, `ConsumerParams.StartOffset` (`FirstOffset` для свечей и регистрации, `LastOffset` для результатов) и `CommitInterval` (пакетный commit результатов), retry+backoff, health-чекеры | реализован (`github.com/segmentio/kafka-go`, без cgo)                                                  |
| Registration (`internal/identity/internal/registration`)                 | Регистрация сервиса                          | Flow читателя→publish→матчинг ответа, повтор запроса                                                                   | реализован                                                                                             |
| Heartbeat (`internal/identity/internal/heartbeat`)                       | Периодический heartbeat                      | Тикер \~5 с, счётчики через узкие интерфейсы, `metadata`                                                               | реализован                                                                                             |
| Candle Consumer (`internal/market/internal/candles`)                   | Приём `market.candle.closed`                 | Порт `Source`/`Delivery` (проверку обёртки и полей свечи делает `internal/market/internal/messaging`), цикл чтения + цепочка `Handler` (`Stats`, `ledger.RetryingHandler` над `strategy.FreshnessGuard`, `LogHandler`), commit после всех обработчиков | реализован                                                                                             |
| Application (`internal/app`)                           | Сценарий запуска                             | Регистрация → запуск heartbeat, свечей и чтения результатов рекомендаций только после `REGISTERED`                      | реализован                                                                                             |
| Strategy Handler (`internal/processing/internal/strategy`)                 | Рекомендация на каждую корректную свечу не старше порога | `Strategy` + `HoldStrategy`, детерминированные `eventId`/`recommendationId`, синхронная публикация через порт `RecommendationPublisher` (реализует `internal/processing/internal/messaging`), `FreshnessGuard` пропускает устаревшие свечи; необязательный `Journal` — проверка дубля и запись до публикации | реализован (Задание 3); стратегию подставляет `cmd/service` (Задание 4), `Journal` — Задание 5                                                                  |
| Strategy Engine (VWAP, `internal/processing/internal/strategy/vwap`)       | Расчёт VWAP, сигналы `BUY`/`SELL`/`HOLD`, закрытие дня | Окно по `runId` + тикер и торговой дате, прогрев, позиция-намерение, `confidence`/`reason`/`metadata`; `strategy.ContractGuard` проверяет решение; `FreshnessGuard.OnStale` (`ledger.StaleRecorder`) подаёт устаревшие свечи в окно; `Snapshot`/`Restore`/`Forget` состояния серии | реализован (Задание 4) |
| Postgres (`internal/processing/internal/postgres`)                         | Хранение свечей, рекомендаций и состояния серий | Пул `pgx` (`pgxpool`), ожидание БД с backoff, встроенные миграции `golang-migrate`, `Store` (транзакции, классификация временных ошибок), компонент `postgres` в `/health`; пароль не попадает в журнал | реализован (Задание 5) |
| Ledger (`internal/processing/internal/ledger`)                             | Журнал обработки свечи и восстановление      | `Journal` (`Prior`/`Record`/`MarkPublished` для `strategy.Handler`), `StaleRecorder`, `SeriesSync` (повторная загрузка серии после сбоя записи), `Restorer` (старт), `RetryingHandler` (повтор при временной ошибке БД); store-интерфейсы объявлены здесь, `internal/processing/internal/postgres` их реализует | реализован (Задание 5) |
| Старт хранилища (`internal/processing/internal/startup`)                   | Шаги старта до регистрации без `os.Exit`: ожидание БД, миграции, восстановление состояния | `AwaitDatabase`, `ApplyMigrations`, `RestoreState`; `Retrier` повторяет шаг с паузами, пока ошибка временная (`ledger.ErrUnavailable`); постоянная ошибка возвращается как `Failure`, отмена контекста — не `Failure`; решение о `fatal` принимает `cmd/service` | реализован (Задание 5) |
| Recommendation Result Consumer (`internal/processing/internal/recommendationresult`) | Чтение `strategy.recommendation.result` для журнала | Bounded context без зависимости от `platform/events`, `platform/broker`, `messaging`: `Result` (инварианты в `NewResult`, `IsFor(Identity)`, `Accepted()`), порт `Source`/`Delivery`, `Consumer.Run` (счётчики `accepted`/`notAccepted`/`Skipped`, INFO «recommendation result received», backoff при сбое `Fetch`); результаты в БД не сохраняются | реализован (2026-12-07) |
| Domain: свеча (`internal/market/internal/market`)                      | Значения предметной области свечи            | `Candle`, `CandleClosed`, `SessionPhase`, `TradingDate`, `SeriesKey`; только stdlib, без JSON                         | реализован                                                                                             |
| Messaging (`internal/identity/internal/messaging`, `internal/market/internal/messaging`, `internal/processing/internal/messaging`)                       | Адаптеры Kafka: wire ↔ доменные типы         | Источник свечей, источник и издатель регистрации, издатель рекомендаций (`secretKey` рекомендации подставляется только здесь; перед `Produce` — проверка формата `validateRecommendationEnvelope`, ошибка `InvalidRecommendationError` без значений полей), источник результатов рекомендаций (порт `recommendationresult.Source`); каждый пакет импортируется только из `module.go` своего модуля | реализован                                                                                             |
| Часы и id (`internal/platform/clock`, `internal/platform/ids`)           | Внедряемое время и UUIDv4                    | `Clock` (`Now`, `After`, `WithTimeout`, `WithDeadline`), `System`, `Fake`; `registration` и `heartbeat` не вызывают `time.Now` и `time.After` напрямую | реализован                                                                                             |
| Lifecycle (`internal/lifecycle`)                       | Запуск и остановка сервиса                   | Порядок: HTTP-сервер, отмена контекста, ожидание фоновых задач (до 10 с), readers, producer, пул БД                  | реализован                                                                                             |
| Fitness-тесты (`internal/archtest`)                    | Проверка направления импортов                | Разбор AST: домен и use cases (в том числе `recommendationresult`) не импортируют адаптеры, `kafka-go`, `pgx`, `config`; JSON только в адаптерах; `recommendationresult` не вызывает `time.Now` и `time.After` напрямую | реализован                                                                                             |
| Сборка (`cmd/service`)                                 | Точка входа; composition root: файлы `main.go`, `fatal.go`, `wiring.go`, `broker.go` (клиент Kafka), `settings.go` (конфигурация модулей); конкретные реализации собираются здесь и в `module.go` модулей | Чтение конфигурации, открытие БД, порядок «ожидание БД → миграции → восстановление → регистрация» (шаги — `internal/processing/internal/startup`, `fatal` на `Failure`), сборка цепочки обработчиков, остановка: читатели, producer, пул БД. Тестовых файлов в `cmd/service` нет | реализован |


## Структура модулей

Сервис состоит из модулей-фасадов в `internal/`. Каждый модуль — пакет с тремя частями:

- `api.go` — публичный контракт: доменные типы под псевдонимами, порты, `Config` и `Deps`; без логики;
- `module.go` — инициализация: `New(...)` собирает адаптеры и сервисы закрытой части, модуль отдаёт
  раннеры и `HealthCheckers()`;
- `internal/` — закрытая часть (домен, use cases, Kafka- и postgres-адаптеры, payload-модели событий);
  правило Go для `internal/` закрывает её от `cmd/service` и соседних модулей.

| Модуль | Содержимое закрытой части | Публичные вспомогательные пакеты |
| ------ | ------------------------- | -------------------------------- |
| `internal/identity` | `account`, `registration`, `heartbeat`, `registrationevents`, `heartbeatevents`, `messaging` | `accounttest` |
| `internal/market` | `market` (домен свечи), `candles`, `candleevents`, `messaging` | `markettest` |
| `internal/processing` | `strategy`, `strategy/vwap`, `strategy/vwap/statecodec`, `ledger` (`storecontract`), `postgres` (`postgrestest`, `migrations`), `startup`, `recommendationresult`, `recommendationevents`, `messaging` | — |

`internal/platform` — общая инфраструктура без бизнес-правил: `broker`, `clock`, `events`
(`Envelope`, `EnvelopeFactory`), `fixtures`, `health`, `httpserver`, `ids`, `retry`. Модули зависят
от `platform`, `platform` модули не импортирует. Между модулями допустимы только зависимости
`processing -> identity` и `processing -> market`; `identity` и `market` друг о друге не знают.

Рантайм-пакеты вне модулей: `internal/app` (сценарий запуска), `internal/config`,
`internal/lifecycle`, `internal/archtest` (fitness-тесты направления импортов и границ фасадов).
`cmd/service` — composition root: `main.go` и `fatal.go` (запуск и выход), `wiring.go` (сборка
модулей, HTTP-сервер, порядок запуска), `broker.go` (клиент и producer Kafka), `settings.go`
(перевод `config.Config` в `Config` модулей); `cmd/service` импортирует корни модулей и `platform`,
но не закрытые части.

## Схемы

Диаграммы в нотации C4. Вызывающий сверху, вызываемый снизу; у каждой стрелки
номер, под схемой — таблица связей с протоколами.

Контекст: сервис, куратор, студент-оператор и единственная внешняя система —
платформа `omsu.7bits.it` (Kafka и HTTP API заданий):

![C4-диаграмма контекста: vwap-reversion, куратор, студент-оператор и платформа omsu.7bits.it](diagrams/c4-context.svg)

Компоненты сервиса: `main` собирает зависимости (в том числе `vwap.Reversion` из
параметров `VWAP_*` в `config`), перед регистрацией ждёт БД, применяет миграции и
восстанавливает состояние через `ledger`, а остановку отдаёт `lifecycle`; `app` запускает
регистрацию, а после `REGISTERED` — heartbeat, приём свечей и чтение результатов
рекомендаций (`recommendationresult`, порт `Source` реализует `messaging`); `candles` читает свечи через
порт `Source`, который реализует `messaging`, и передаёт корректную свечу в
`ledger.RetryingHandler`, а тот — в `internal/processing/internal/strategy`. Внутри него `FreshnessGuard`
проверяет возраст свечи, `Handler` формирует рекомендацию, а `ContractGuard` проверяет
решение стратегии: отдельного блока на схеме у них нет. Решение по свече считает
`internal/processing/internal/strategy/vwap` (Strategy Engine (VWAP): окно по `runId` + тикер и торговой дате,
сигналы `BUY`/`SELL`/`HOLD`); для устаревшей свечи `FreshnessGuard` только обновляет его
окно (`Observe`), рекомендацию не публикует. Конверты Kafka собирает `messaging`
(рекомендации, регистрация) и `heartbeat`, транспорт — `internal/platform/broker`:

![C4-диаграмма компонентов vwap-reversion: пакеты internal, адаптеры messaging и broker, вызовы до Kafka платформы и до PostgreSQL](diagrams/c4-component-service.svg)

`ledger` (журнал, восстановление, повтор) и `postgres` (хранилище и миграции) показаны
отдельными блоками, PostgreSQL 17 — хранилищем под ними; `State Codec (VWAP v1)` кодирует
состояние серии для `postgres` по порту `ledger.StateCodec`. Таблицы БД и топики Kafka
перечислены в таблице связей под схемой, а состав таблиц — в разделе «Хранилище
состояния».

Стрелка на схеме — вызов, а не импорт: `messaging` реализует порты `candles`,
`registration`, `recommendationresult` и `strategy`, поэтому в коде импортирует их, а не наоборот. Зависимости
направлены внутрь: домен (`market`, `strategy`, `strategy/vwap`, `account`) не импортирует
`platform/events`, `platform/broker`, `messaging`, `platform/httpserver`, `config`, `kafka-go` и `pgx`; `candles`,
`registration`, `recommendationresult`, `app` и `ledger` — тоже; `postgres` не импортирует `events` и `strategy`;
`messaging` каждого модуля импортируется только из `module.go` этого модуля. `market`, `platform/events` и
пакеты `*events`, `clock`, `ids`, `retry` и `account` на схеме не показаны: у них нет вызовов между
компонентами, только типы. Правила проверяет `internal/archtest`.

Источник правды — JSON-модели `docs/diagrams/c4-context.json` и
`docs/diagrams/c4-component-service.json`. `.svg` рендерится из модели навыком
`docs-c4` и руками не правится:

```bash
python3 <docs-c4>/scripts/check-c4.py docs/diagrams/c4-component-service.json --no-svg
python3 <docs-c4>/scripts/render.py docs/diagrams/c4-component-service.json
```

В `.svg` записан хеш модели: `check-c4.py` без `--no-svg` падает, если модель
правили после рендера.

## Роли

- **Куратор практики (заказчик)** — формулирует задание на `omsu.7bits.it`,
принимает результат по критериям приёмки.
- **Разработчик-студент (он же оператор)** — проектирует, реализует, собирает,
запускает и поддерживает сервис локально; единственный человек в проекте на
этом этапе.
- **Владелец платформы `omsu.7bits.it`** — отвечает за внешний API заданий и
(в будущих заданиях) за контракт событий регистрации/обмена данными.

Шаблонные роли (PM, QA, SRE, DBA и т.п.) не введены — в учебном
одноразработческом проекте они не нужны.

## Инструменты (с обоснованием)


| Инструмент                                  | Выбор                                                      | Почему этот, а не альтернатива                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| ------------------------------------------- | ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Git-хостинг                                 | GitHub                                                     | Бесплатный, привычный, интеграция с GitHub Actions без доп. настройки инфраструктуры.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Язык и каркас                               | Go + `net/http` (stdlib)                                   | Для одного эндпоинта `/health` и будущего небольшого числа маршрутов полноценный фреймворк (`chi`, `gin`) — лишняя зависимость и лишний слой абстракции; stdlib `net/http` даёт таймауты, `ServeMux` и `Server.Shutdown` без внешних пакетов, что держит число зависимостей минимальным (прямых сторонних зависимостей три: Kafka-клиент, драйвер PostgreSQL и инструмент миграций, см. строки «Брокер сообщений», «БД» и «Миграции») и снижает поверхность атаки.                                                                                                                                                                                                                                                                                                                                                                       |
| Контейнеризация                             | Docker (multi-stage: `golang:1.26-alpine` → `alpine:3.20`) | Multi-stage убирает тулчейн из финального образа; `alpine`, а не `scratch`, выбран ради CA-сертификатов — в Задании 2 они действительно нужны TLS-подключению к Kafka (SASL\_SSL), что подтверждает решение Задания 1. `docker compose` поднимает `service` и `postgres` и ждёт готовности БД (`depends_on` с `service_healthy`). |
| Тестирование                                | `go test` (stdlib) + `net/http/httptest`                   | Встроено в Go, не требует отдельного test-runner'а; `httptest` достаточен для проверки HTTP-хендлеров без поднятия реального сокета. Kafka-зависимый код (`internal/platform/broker`, пакеты `messaging` модулей) тестируется через DI-интерфейсы (fake Producer/Consumer), без сети; `internal/identity/internal/registration` и `internal/market/internal/candles` — через fake'и своих портов, время — через `clock.Fake`. Формат wire и состояния стратегии v1 закреплён golden-файлами (`internal/platform/events/testdata`, `internal/processing/internal/strategy/vwap/testdata`), направление импортов проверяет `internal/archtest`. Код с БД проверяется интеграционными тестами на реальном PostgreSQL: DSN берётся из `POSTGRES_TEST_DSN` (пусто — тест пропускается), на каждый тест создаётся временная база, схема поднимается теми же миграциями. `testcontainers-go` не подключён: временный контейнер `postgres:17-alpine` поднимается вручную. |
| CI                                          | GitHub Actions                                             | Нативная интеграция с GitHub-хостингом репозитория; пайплайн `.github/workflows/ci.yml` введён по решению автора (2026-12-08, заменяет решение от 2026-12-07 «workflow не добавляем»): job `lint` — `golangci-lint fmt --diff` и `golangci-lint run` (v2.15.0, как в `.githooks`), job `test` — `go build`, `go vet`, `go test -race` с service-контейнером `postgres:17-alpine` и `POSTGRES_TEST_DSN`, интеграционные тесты не пропускаются.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| Трекер задач                                | GitHub Issues                                              | Привязан к тому же репозиторию, не требует отдельного сервиса для одного разработчика. Решение принято и реализовано в Задании 2: 5 issues на `omsu-informational-systems/alexey-shishin-go` (Kafka-подключение, регистрация, приём свечи, публикация `HOLD`, реализация стратегии), ссылка — в README. В Задании 3 требования привязаны к этим задачам, их состояние — в [requirements.md](requirements.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Документация                                | Markdown в репозитории (`docs/`, `README.md`)              | Версионируется вместе с кодом, не требует отдельного вики-движка.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| БД | PostgreSQL 17 (`postgres:17-alpine`); драйвер и пул — `github.com/jackc/pgx/v5` v5.13.0 (`pgxpool`) | СУБД задана Заданием 5 («PostgreSQL и восстановление состояния»). Версия образа закреплена на `17`: образ PostgreSQL 18 и новее хранит данные в `/var/lib/postgresql`, а том в `docker-compose.yaml` смонтирован в `/var/lib/postgresql/data`. `alpine` — как у остальных образов проекта. `pgx` v5 — чистый Go, собирается при `CGO_ENABLED=0` из `Dockerfile`; он даёт пул и типы ошибок `pgconn` (SQLSTATE, `ConnectError`), по которым `internal/processing/internal/postgres` отличает временную ошибку от постоянной (FR-33, FR-34). |
| Миграции | `github.com/golang-migrate/migrate/v4` v4.20.1 (`source/iofs`, `database/pgx/v5`); файлы `up`/`down` встроены в бинарь через `embed` | Файлы — чистый SQL без аннотаций: у `goose` версия и направление задаются комментариями в самом файле. Правило проекта такие комментарии допускало бы как требование формата, но выбор сделан ради простых SQL-файлов. Через `embed` и `iofs` миграции становятся частью бинаря: `Dockerfile` не менялся, отдельного контейнера и CLI для миграций нет, схема всегда соответствует версии кода. Advisory lock драйвера не даёт двум экземплярам применять миграции одновременно; драйвер `pgx/v5` — чистый Go, `CGO_ENABLED=0` сохраняется. Миграции идут через отдельное соединение `database/sql` (`stdlib`), чтобы закрытие мигратора не закрывало общий пул. |
| Подключение к БД | Отдельные переменные `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_SSLMODE`; строка подключения собирается в коде | Имена совпадают с переменными образа `postgres`, поэтому compose подставляет одни и те же значения обоим контейнерам. Пароль не вшит в готовый URL, а `postgres.Params.String()` и ошибки его не раскрывают. |
| Брокер сообщений                            | Kafka                                                      | Выбор задан платформой `omsu.7bits.it` (события `account.registration.*`, `account.service.heartbeat`, `market.candle.closed`) — не альтернатива, а внешнее требование. В Задании 2 реализован клиентом **`github.com/segmentio/kafka-go`** — pure Go без cgo/librdkafka, в отличие от `confluent-kafka-go`. Выбор принципиален для multi-stage Alpine-сборки: `confluent-kafka-go` тянет `librdkafka-dev`/`gcc` в builder и `librdkafka.so` в runtime, что либо ломает `CGO_ENABLED=0`, либо требует Alpine-специфичных dev-пакетов и усложняет Dockerfile; `kafka-go` даёт встроенный `sasl/scram` под SCRAM-SHA-256 и модель ручного commit (`enable.auto.commit=false`-эквивалент) без этой цены. |
| Среда разработки                            | Любая с поддержкой Go (не фиксируется)                     | Сборка и запуск не зависят от IDE (`go build`, `Docker`); конкретный редактор — личный выбор разработчика, не влияет на результат.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |


## Допущения и открытые вопросы

1. **Решено в Задании 4.** Имя сервиса — `vwap-reversion`, стратегия — возврат к
 VWAP; окно, пороги и размер входа заданы переменными `VWAP_*`, значения по
 умолчанию описаны в разделе «Стратегия». Это инженерные допущения для минутных
 свечей, бэктестом они не подобраны.
2. **Решено в Задании 2.** Формат `account.registration.*` задокументирован
 в `internal/platform/events` (`Envelope`) и
 `internal/identity/internal/registrationevents` (`RegistrationRequestPayload`/`RegistrationResultPayload`), топики — в
 `internal/config` (`TOPIC_REGISTRATION_REQUEST`/`_RESULT`).
3. **Открытый вопрос (источник версии), формат проверяется с 2026-12-07.** Источник
 поля `version` в финальной системе: сейчас статичный дефолт `0.1.0` или значение
 `SERVICE_VERSION`, заданное вручную; не определено, будет ли версия проставляться
 из CI/тега при релизе. Формат при этом проверяется: строгий SemVer 2.0.0 без
 префикса `v`, пробелы по краям отбрасываются, недопустимое значение — выход с кодом 1
 на старте (FR-36 в [requirements.md](requirements.md)). Тег `vX.Y.Z` нужно резать до
 `X.Y.Z` до передачи в `SERVICE_VERSION` или `--build-arg`.
4. **Решено в Задании 5.** БД — PostgreSQL 17, схема — три таблицы и
 `schema_migrations` (раздел «Хранилище состояния»), в `/health` есть компонент
 `postgres`.
5. **Решено в Задании 2.** Трекер задач — GitHub Issues на
 `omsu-informational-systems/alexey-shishin-go`, 5 задач (Kafka-подключение,
 регистрация, приём свечи, публикация `HOLD`, реализация стратегии),
 ссылка — в README. CI-пайплайн (GitHub Actions) не вводится — решение
 автора, 2026-12-07.
6. **Решение (сверх буквального текста задания).** Heartbeat
 (`account.service.heartbeat`, \~5 с) включён в объём, хотя не упомянут в
 буквальном тексте инструкций/acceptance Задания 2. Причина: без свежего
 heartbeat платформа быстро переводит сервис в `STALE`/`OFFLINE` в UI даже
 после успешной регистрации — это ломает наблюдаемость, которую сам
 `getting-started.md` платформы закладывает в типовой первый запуск.
 Стоимость низкая (тот же producer/envelope, что и для регистрации).
7. **Решение.** `KAFKA_GROUP_ID` — один env, код добавляет суффиксы
 (`.registration`, `.candles`) для разных `Reader` (`broker.GroupID`; сейчас ещё `.recommendation-results`), чтобы
 каждый студент получал полный поток свечей/результатов регистрации, а не
 часть, при сохранении одного base-значения в конфигурации. Не путать с
 `GROUP_ID`: учебная группа (`groupId` в событиях) одинакова у всех студентов
 группы, а Kafka `group.id` обязан быть уникальным для каждого студента, иначе
 студенты делят разделы темы и получают поток частями.
8. **Решено в Задании 2.** `status` в `account.service.heartbeat` — `"UP"` (глава
 `registration-and-heartbeat` документации платформы). `ONLINE/STALE/OFFLINE` —
 статусы, которые платформа сама вычисляет по давности сигнала, сервис их не
 отправляет; см. `heartbeatevents.HeartbeatStatusUp`.
9. **Решено в Задании 2.** Реальные `secretKey` и Kafka-логин/пароль выдаёт
 преподаватель, публичного API для их получения нет; они лежат только в `.env`
 и в Git не попадают. Тема свечей — `market.candle.internal`, подтверждена
 преподавателем. Живая проверка 2026-11-27: платформа отвечает `REGISTERED`,
 в том числе при повторном запуске с теми же идентификаторами, свечи
 `market.candle.closed` приходят. Код, конфигурация и юнит-тесты от реальных
 значений не зависят (DI-фейки).
10. **Открытый вопрос к преподавателю (Задание 3), частично закрыт замером.**
 Значение окна ожидания рекомендаций. В документации платформы числа нет: окно
 задаётся настройкой запуска, фиксированных 20 секунд нет, в свече срока нет.
 Замер 2026-12-06 по `strategy.recommendation.result` (585 результатов
 `ACCEPTED` на 108 свечей, результат через 20,04–50,2 с после публикации свечи,
 медиана 23,1 с) даёт оценку около 20 с. Это эмпирическая оценка, преподаватель
 её не подтвердил. Порог возраста свечи по умолчанию (50 с, решение
 пользователя 2026-12-08) выше этой оценки: при перезапуске сервис догоняет
 очередь, и свечи возрастом около 49 с пропускались. Рекомендации на свечи
 возрастом от 20 до 50 с могут прийти после закрытия окна (R-13 в
 [requirements.md](requirements.md)). Порог меняется переменной
 `RECOMMENDATION_MAX_CANDLE_AGE`. Подробности и второй открытый вопрос — в
 [requirements.md](requirements.md) (Q-1, Q-2).
11. **Решение (Задание 3).** «Одна рекомендация на валидную свечу не старше
 порога» — одна публикация на одну обработку свечи плюс одинаковые `eventId` и
 `recommendationId` при повторной доставке: Kafka доставляет «не менее одного
 раза», точное «один раз» недостижимо. Рекомендация отправляется и на свечу
 прогрева (`isWarmup`). На устаревшую свечу рекомендации нет.
12. **Решение (Задание 3).** Свечи старше порога пропускаются без публикации:
 после простоя сервиса архивные свечи стоят в очереди перед текущими. 2026-12-06,
 до введения порога, группа `<KAFKA_GROUP_ID>.candles` отставала на 3097 и 5890
 сообщений на двух разделах; из 108 текущих свечей ответ ушёл на 30, ни один не
 уложился в 20 с, на архивные свечи опубликовано 2723 бесполезные рекомендации.
 Возраст считается по часам хоста и `occurredAt` свечи: если часы хоста
 опережают платформу больше чем на порог, ответы прекращаются; `candleAgeMs` в
 журнале это показывает (риск R-12 в [requirements.md](requirements.md)).
13. **Решение (Задание 4, уточнено 2026-12-07).** Позиция стратегии — её намерение:
 виртуальная позиция в лотах ведётся по собственным опубликованным решениям,
 исполнение считается полным. Результат приходит позже окна и не на каждую
 рекомендацию (глава `recommendation-result`), поэтому к позиции он не применяется;
 сервис читает `strategy.recommendation.result` только для журнала (пункт 25).
 Расхождение с портфелем безопасно: закрывающую операцию без позиции или с
 неверным направлением платформа пропускает (`recommendation-event`). Сверка
 позиции с результатами платформы (R-14) вне объёма.
14. **Решение (Задание 4).** «Окно из последних `N` свечей» и «состояние индикаторов
 отдельно для каждой торговой даты» совмещены так: окно на пару `runId` + тикер
 охватывает только текущую `tradingDate`, на новой дате окно и прогрев начинаются
 заново. Иначе вчерашние цены смешивались бы с сегодняшними на первых свечах дня.
15. **Решение (Задание 4, подтверждено пользователем 2026-12-06).** Входы разрешены
 только в фазах `MAIN_SESSION` и `MAIN_SESSION_WARMUP`; в `FLATTEN`,
 `OUTSIDE_MAIN_SESSION`, а также при пустой или неизвестной фазе новая позиция не
 открывается. Это строже буквы задания (оно запрещает только `FLATTEN` и
 `OUTSIDE_MAIN_SESSION`): новое значение фазы не должно молча открывать позиции.
 Закрытие разрешено в любой фазе.
16. **Решение (Задание 4).** Закрытие дня каскадом: `CLOSE` на свече `FLATTEN`; если
 её не было — в `OUTSIDE_MAIN_SESSION`; если не было и этого — на первой свече
 новой торговой даты до любых входов. Платформа не создаёт искусственных свечей
 (`candle-event`), а у неликвидного тикера свечи `FLATTEN` может не быть.
 «Штатный сценарий» — закрытие в `FLATTEN`; остальное — запасные пути.
17. **Решение (Задание 4, подтверждено пользователем 2026-12-06).** Короткая продажа
 по умолчанию разрешена (`VWAP_ALLOW_SHORT=true`); документация о портфеле студента
 молчит, живой прогон 2026-12-07 показал, что шорт на нём открывается и закрывается
 (Q-3 в [requirements.md](requirements.md)).
18. **Решение (Задание 4, подтверждено пользователем 2026-12-06).** Устаревшие свечи
 (старше порога возраста) не получают рекомендации, но обновляют окно и VWAP через
 `FreshnessGuard.OnStale`. Без этого при отставании группы окно имело бы дыры, а
 результат зависел бы от часов хоста.
19. **Решено в Задании 5 (в Задании 4 было ограничением).** Окно, позиция и остальное
 состояние серий хранятся в БД и восстанавливаются при старте до регистрации: после
 перезапуска посреди дня VWAP продолжается с прежнего окна. Только после сброса
 состояния он снова строится от первой увиденной свечи (`metadata.windowFrom` это
 показывает), а открытая на платформе позиция стратегией не закрывается (R-15).
 Повторный запуск того же `runId` с началом последовательности заново даёт
 `DEGRADED`-`HOLD`, пока не сброшено состояние серии (`candleTime` идёт назад, R-16);
 процедура сброса — в [requirements.md](requirements.md#сброс-состояния).
20. **Решение (Задание 5).** Дедупликация идёт только по `eventId` свечи
 (`source_event_id`). Свеча с новым `eventId` и прежним `candleTime` — другое событие
 платформы: стратегия обрабатывает её сама (повтор последней свечи возвращает прежнее
 решение). Как платформа ведёт себя при повторном запуске, неизвестно (Q-2, Q-6 в
 [requirements.md](requirements.md)).
21. **Решение (Задание 5).** Неопубликованная рекомендация на устаревшей свече не
 переотправляется: она устарела, `published_at` остаётся `NULL` (R-23). Фоновой досылки
 нет, она относится к темам второго семестра.
22. **Решение (Задание 5).** В БД попадают только свечи, прошедшие проверку и дошедшие до
 стратегии (`DECIDED`, `OBSERVED`); некорректные и неразобранные не сохраняются.
 Последний `sequenceNumber` для heartbeat берётся из свечи с наибольшим `processed_at`;
 счётчики `processedCandles` и `publishedRecommendations` с начала процесса.
23. **Ограничение (Задание 5).** Остаточные риски записаны в
 [requirements.md](requirements.md): повторная публикация при сбое между `Produce` и
 `published_at` (R-24), `dirty`-БД после обрыва миграции (R-25), вечное ожидание при
 `*pgconn.ConnectError` постоянной природы (R-26), таблицы без очистки (R-27),
 подмена решения `ContractGuard` без отката позиции (R-28).
24. **Решение (2026-12-07).** Исходящая `strategy.recommendation.created` проходит
 проверку формата в `internal/processing/internal/messaging` до `Produce`. Правила взяты из главы
 `recommendation-event` платформы (перечень — FR-37 в
 [requirements.md](requirements.md)), а не из текста Задания 3: правило «всегда `HOLD`»
 в проверку не входит. Ошибка (`InvalidRecommendationError`) называет только поля и
 правила, без значений, поэтому `secretKey` в журнал и текст ошибки не попадает.
 Отказ не повторяется: рекомендация остаётся неопубликованной, свеча не фиксируется,
 повторная доставка отклоняется снова (R-29, тот же класс, что R-23). Смена
 `SERVICE_NAME` и идентичности оставляет сохранённые неопубликованные рекомендации
 неотправляемыми. Нулевой `Decision` отвергает домен (`strategy.NewRecommendation`).
25. **Решение (2026-12-07), реализовано.** Пункт Issue #4 «читает
 `strategy.recommendation.result`», прежде не реализованный, реализован 2026-12-07.
 Читатель — отдельный bounded context `internal/processing/internal/recommendationresult`, группа
 `<KAFKA_GROUP_ID>.recommendation-results`, старт с конца темы (тема общая для всех
 студентов, около 152 877 сообщений на замере 2026-12-07, историю не читаем),
 пакетный commit раз в 2 с. Свои результаты (`accountId` + `strategyId`) пишутся в
 журнал со счётчиками `accepted`/`notAccepted` в памяти; чужие и неразобранные
 пропускаются с commit без записи, неразобранные считаются в `Skipped`. `recommendationStatus` — открытый тип, гарантирован
 только `ACCEPTED`. Компонент в `/health` не добавлен по решению автора: сбой читателя
 виден только в журнале, свечи, регистрацию и heartbeat он не останавливает; heartbeat
 не менялся. Состояние стратегии результаты не меняют и в БД не сохраняются; сверка
 позиции (R-14) и дедупликация результатов вне объёма.
