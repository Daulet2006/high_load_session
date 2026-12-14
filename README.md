# OmniStock: омниканальная платформа заказов и складских остатков

Магазин продаёт один и тот же товар одновременно в Kaspi, на своём сайте и в офлайн-кассе (POS). Главная задача системы: **ни при какой нагрузке не продать больше, чем есть на складе**, даже если заказы из разных каналов приходят одновременно, сервисы падают, а сообщения дублируются или приходят не по порядку.

Проект собран как реальный продукт, который можно развивать дальше (SaaS для магазинов, продающих в нескольких каналах), и при этом показывает на практике все темы курса Data-Intensive Applications.

![architecture](docs/architecture.png)

Диаграмма: [`docs/architecture.svg`](docs/architecture.svg) (PNG для Canvas: [`docs/architecture.png`](docs/architecture.png)).
Контракты событий и API: [`docs/CONTRACTS.md`](docs/CONTRACTS.md). Шпаргалка к защите: [`docs/DEFENSE.md`](docs/DEFENSE.md).

## Быстрый старт

Нужно: Docker Desktop (≥ 6 GB RAM для Docker), PowerShell 7 (`pwsh`). Go 1.27 нужен только для `encbench` и тестов.

```powershell
docker compose up -d --build        # 25 контейнеров, первый билд ~3-5 мин
docker compose ps                   # все healthy, kafka-init и mongo-init Exited (0)
pwsh ./scripts/seed.ps1             # каталог из 14 товаров на 2 шардах
pwsh ./scripts/demo.ps1             # пошаговое демо (Enter между шагами), -NoPause, -From 5
docker compose down -v              # остановить и удалить данные
```

**Веб-консоль: http://localhost:8090** (сервис `console`, без внешних зависимостей, работает офлайн):

- **Поток**: схема сервисов и топиков Kafka, по которой в реальном времени бегут события (консоль читает все партиции и декодирует Protobuf в JSON). Кнопки сценариев: заказ, отказ оплаты с компенсацией, 5 дублей вебхука Kaspi, распродажа 30 заказов разом, пополнение склада, сбой Kaspi с DLQ. Для последнего заказа видны шаги саги, `order_history` и остаток в inventory, MongoDB и Kaspi.
- **API**: интерактивная документация по OpenAPI 3 ([`services/console/web/static/openapi.json`](services/console/web/static/openapi.json)), 37 эндпоинтов всех сервисов. Для каждого: что происходит внутри, какие события публикуются, форма запроса, ответ с заголовками, события Kafka после запроса и готовый `curl`.
- **Кластер**: брокеры Kafka с лидерами и ISR партиций, лидер inventory и fencing token (кнопка «заморозить лидера»), репликация PostgreSQL, MongoDB replica set, circuit breakers, настройки сбоев платежей, остатки и их копии, карта шардов, статистика ROLLUP.

Вкладку можно открыть по ссылке: `http://localhost:8090/#api`, `#cluster`.

Сценарии отказов (каждый самодостаточный, ~1 мин):

| Скрипт | Что показывает |
|---|---|
| `scripts/chaos/kafka-broker-down.ps1` | RF=3, min.insync=2: 1 брокер упал → работаем; 2 брокера → Kafka отказывает в записи, события ждут в outbox, после восстановления доходят |
| `scripts/chaos/leader-failover.ps1` | etcd: падение лидера → перевыборы за ~3 с; «замороженный» лидер (zombie) отклоняется базой по fencing token |
| `scripts/chaos/mongo-failover.ps1` | `docker kill` primary MongoDB → выборы за ~10 с, каталог продолжает работать |
| `scripts/chaos/replica-lag.ps1` | лаг реплики 5 с: eventual-чтение не видит заказ, read-your-writes (по WAL LSN) видит |
| `scripts/chaos/sync-replication.ps1` | синхронная репликация: реплика упала → COMMIT блокируется (CAP на практике) |
| `scripts/chaos/marketplace-outage.ps1` | Kaspi API недоступен → retry с jitter → circuit breaker OPEN → DLQ → replay |
| `scripts/chaos/late-payment.ps1` | payment-service лежит → бронь истекла → заказ отменён → оплата пришла позже → автоматический refund |
| `scripts/chaos/consumer-down.ps1` | consumer выключен → lag в Kafka растёт → после старта дочитывает, ничего не потеряно |

Нагрузочные тесты (k6 в Docker, ничего ставить не нужно):

```powershell
make race MODE=naive      # или: docker run --rm -i --network omnistock_default -v "${PWD}/loadtest:/scripts" grafana/k6 run -e MODE=naive /scripts/pos-race.js
make race MODE=atomic
make flash                # 1000 покупателей, 50 единиц товара, через всю сагу
```

## Сервисы

| Сервис | Ответственность | Хранилище | Порт (host) |
|---|---|---|---|
| **order-service** | приём заказов из всех каналов, оркестратор саги, идемпотентность | PostgreSQL primary `:5441` + streaming replica `:5446` | 8081 |
| **inventory-service ×2** | товары и остатки, резервирование, gRPC-API, истечение броней (на лидере) | PostgreSQL, 2 шарда `:5443`, `:5444` | 8082, 8083 (gRPC 9191, 9192) |
| **payment-service** | mock-провайдер платежей, double-entry ledger, refunds | PostgreSQL `:5445` | 8084 |
| **catalog-service** | CQRS read model: поиск, фильтры, фасеты | MongoDB replica set ×3 `:27021-27023` | 8085 |
| **channel-sync-service** | выгрузка остатков в маркетплейсы, приём вебхуков Kaspi | stateless (состояние в Kafka) | 8086 |
| **marketplace-mock** | эмулятор Kaspi/сайта: offers API, сбои, дубли вебхуков | in-memory | 8087 |
| Kafka ×3 (KRaft) | шина событий | log | 29092-29094 |
| etcd ×3 | консенсус: выбор лидера, fencing | Raft log | 2379 |
| **console** | веб-консоль: живой поток Kafka (SSE), OpenAPI, состояние кластера, прокси `/svc/{service}/...` | нет | 8090 |
| Kafka UI | топики, партиции, consumer lag | нет | 8080 |

Все сервисы написаны на **Go** (один модуль `omnistock`, общая библиотека в `pkg/`), чтобы весь код читался одинаково и его было легко менять на защите.

## Как темы курса реализованы в коде

| Тема (баллы) | Реализация | Где смотреть |
|---|---|---|
| **Architecture & Foundations** (10) | database-per-service; синхронно REST (клиенты) и gRPC (цены/наличие), асинхронно Kafka (сага); надёжность (outbox, retries, DLQ), масштабируемость (шарды, партиции, реплики), сопровождаемость (слои, pure state machine, тесты) | `docker-compose.yml`, `services/*/cmd/*/main.go` |
| **Data models, Query, Storage** (15) | реляционная модель (заказы, остатки, ledger) + JSONB-атрибуты; документная модель в MongoDB (каталог); B-tree composite, GIN `jsonb_path_ops`, partial index, text index, wildcard index; keyset pagination, `GROUP BY ROLLUP`, aggregation pipeline `$facet/$bucket`; `EXPLAIN ANALYZE` через API; Kafka как append-only log и log compaction | `services/*/internal/**/schema.sql`, `services/catalog-service/internal/catalog/catalog.go`, `GET /admin/explain/{name}` |
| **Encoding & Data Formats** (5) | Protobuf для всех событий и gRPC, JSON на внешнем REST; envelope с `oneof`; эволюция схемы (поле `warehouse` добавлено позже); `buf lint` + `buf breaking` | `proto/`, `tools/encbench`, `pkg/events/compat_test.go`, `make proto-breaking` |
| **Replication & Partitioning** (10) | PG streaming replication (async/sync), MongoDB replica set, Kafka RF=3; hash-шардинг inventory через 16 виртуальных бакетов; RANGE-партиционирование `stock_movements` по месяцам; Kafka-партиции по ключу | `deploy/postgres/*`, `services/inventory-service/internal/shard/router.go`, `deploy/kafka/create-topics.sh` |
| **Transactions & Consistency** (15) | ACID + transactional outbox; атомарный условный UPDATE против lost update; `FOR UPDATE`; SERIALIZABLE (SSI) против write skew; deferred constraint trigger; сага с компенсациями вместо 2PC; Idempotency-Key, inbox; read-your-writes по LSN | `services/inventory-service/internal/store/store.go` (`ApplyDelta`), `.../service/pos.go`, `services/payment-service/internal/ledger/ledger.go`, `services/order-service/internal/saga/saga.go` |
| **Distributed Systems** (10) | таймауты, retry с exponential backoff + jitter, circuit breaker, DLQ, graceful shutdown, health checks, частичные отказы, zombie-лидер и fencing, версии вместо часов | `pkg/retry`, `pkg/breaker`, `services/channel-sync-service`, `scripts/chaos/*` |
| **Consistency & Consensus** | etcd (Raft) leader election + fencing token; Kafka KRaft; выборы в MongoDB; сильная консистентность остатка vs eventual каталога/маркетплейсов/реплики | `pkg/election/election.go`, `services/inventory-service/cmd/inventory-service/main.go` (`runExpirer`) |
| **Event-Driven Architecture** (15) | оркестрируемая сага на 4 топиках, at-least-once + идемпотентные consumers, порядок по ключу, compacted-топики как таблицы, DLQ, consumer groups и масштабирование | `pkg/kafkax`, `pkg/outbox`, `pkg/inbox`, `services/*/internal/messaging` |

## Измеренные результаты (локально, Docker Desktop)

| Эксперимент | Результат |
|---|---|
| POS, 300 параллельных продаж, остаток 50, `naive` (READ COMMITTED read-modify-write) | продано **300** (перепродажа 250, потерянных обновлений ~285) |
| то же, `atomic` / `for_update` / `serializable` | продано ровно **50**, инварианты выполнены |
| Ledger: 20 параллельных списаний по 100 с баланса 1000 | READ COMMITTED: 19 успешных, баланс **−900** (write skew); SERIALIZABLE: 10 успешных, баланс 0, ~100 автоматических повторов |
| Flash sale: 1000 заказов через всю сагу, остаток 50 | ~950 заказов принято API, **ровно 50 CONFIRMED**, остальные CANCELLED (OUT_OF_STOCK), `available = 0` |
| Сага end-to-end (заказ → резерв → оплата → подтверждение) | ~0.3 с |
| Отказ лидера inventory (etcd lease TTL 5 с) | новый лидер через ~3 с |
| `docker kill` primary MongoDB | новый primary через ~10 с |
| OrderCreated: JSON vs Protobuf | 379 B vs 185 B (49%), кодирование+декодирование ~2× быстрее |

## Структура репозитория

```
proto/                       .proto контракты (events, inventory gRPC), baseline для buf breaking
gen/                         сгенерированный Go-код (buf generate)
pkg/                         общая библиотека: kafkax, outbox, inbox, election, retry, breaker, pgxx, httpx
services/
  order-service/             cmd/ + internal/{saga,service,store,api,messaging,invclient}
  inventory-service/         cmd/ + internal/{shard,store,service,api,messaging}
  payment-service/           cmd/ + internal/{ledger,api}
  catalog-service/           cmd/ + internal/catalog
  channel-sync-service/      cmd/ + internal/sync
  marketplace-mock/          cmd/
  console/                   cmd/ + internal/live (Kafka tail, SSE) + web/static (HTML, JS, openapi.json)
deploy/                      postgres (репликация), mongo (rs.initiate), kafka (топики)
loadtest/                    k6: pos-race.js, flash-sale.js
scripts/                     demo.ps1, seed.ps1, chaos/*.ps1
tools/encbench/              JSON vs Protobuf + эволюция схемы
docs/                        architecture.svg/png, CONTRACTS.md, DEFENSE.md
```

Схемы баз данных: `services/order-service/internal/store/schema.sql`, `services/inventory-service/internal/store/schema.sql`, `services/payment-service/internal/ledger/schema.sql`, `pkg/outbox/outbox.go` и `pkg/inbox/inbox.go` (общие таблицы), индексы MongoDB в `services/catalog-service/internal/catalog/catalog.go` (`ensureIndexes`).

## Ключевые архитектурные решения

1. **Database per service.** Ни один сервис не читает чужую базу, данные между ними идут только событиями или через API. Плата за это: нет межсервисных JOIN и транзакций, поэтому нужна сага.
2. **Inventory как единственный источник правды по остатку.** Проверка в order-service (по gRPC) оптимистичная, она быстро отсекает заведомо невозможное. Решает атомарный `UPDATE ... WHERE available >= qty` в inventory. Поэтому при flash sale API принимает ~950 заказов, а подтверждается ровно 50.
3. **Transactional outbox вместо dual write.** Изменение и событие записываются в одной локальной транзакции, а relay публикует их в Kafka. Если Kafka недоступна, событие ждёт и не теряется.
4. **At-least-once + идемпотентность вместо exactly-once.** Используем kafka-go без транзакций Kafka. Дубликаты гасятся таблицей `inbox`, PK `(order_id, sku)`, PK `payments(order_id)`, версиями в `stock.changes` и Idempotency-Key на входе.
5. **Сага с оркестрацией, а не 2PC.** 2PC блокирует ресурсы и зависит от координатора. Сага даёт доступность ценой временной неконсистентности (статус PENDING) и требует компенсаций. Логика вынесена в чистую функцию `saga.Decide`, она покрыта тестами.
6. **Шардинг по хэшу через виртуальные бакеты.** Ровное распределение, а добавление шарда переносит целые бакеты. Минус: запросы не по ключу превращаются в scatter/gather.
7. **Лидер через etcd + fencing.** Истечением броней занимается ровно один экземпляр. Защита от «зомби-лидера» реализована в базе (`leader_fence`), а не в коде, который может зависнуть.
8. **CQRS для каталога.** Запись нормализована и шардирована, чтение денормализовано в MongoDB с текстовым поиском и фасетами. Чтение eventually consistent, порядок и дубли гасятся версиями.
