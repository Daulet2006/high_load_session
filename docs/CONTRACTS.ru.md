# Контракты: события, API, гарантии

[English](CONTRACTS.md) | **Русский** | [Қазақша](CONTRACTS.kk.md)

Источники: события в [`events.proto`](../contracts/proto/omnistock/events/v1/events.proto), gRPC в [`inventory.proto`](../contracts/proto/omnistock/inventory/v1/inventory.proto), REST в [`openapi.json`](../services/console/web/static/openapi.json) (его же можно листать в консоли на вкладке API).

## Содержание

- [Формат сообщений Kafka](#формат-сообщений-kafka)
- [Топики](#топики)
- [Сага заказа](#сага-заказа)
- [Правила идемпотентности](#правила-идемпотентности)
- [Эволюция схемы](#эволюция-схемы)
- [REST API](#rest-api)

## Формат сообщений Kafka

| Часть | Содержимое |
|---|---|
| Value | Protocol Buffers, бинарный. У каждого топика свой envelope; само событие задаётся через `oneof payload`. |
| Key | `order_id` для топиков саги, `sku` для топиков остатков и товаров. Ключ выбирает партицию (murmur2, как у Java-клиента), поэтому события одного заказа или товара читаются в порядке записи. |
| Headers | `event-type` (например `OrderEvent.created`), `content-type: application/x-protobuf` |
| EventMeta | в каждом событии: `event_id` (UUID, для дедупликации), `occurred_at`, `producer` |
| Доставка | at-least-once: outbox relay и commit offset после обработки. Каждый consumer идемпотентен. |

## Топики

| Топик | Envelope | Ключ | Партиции | Producer | Consumers | Политика |
|---|---|---|---|---|---|---|
| `order.events` | `OrderEvent {created, confirmed, cancelled}` | order_id | 6 | order | inventory | delete |
| `payment.commands` | `PaymentCommand {request, refund}` | order_id | 6 | order | payment | delete |
| `payment.events` | `PaymentEvent {succeeded, failed, refunded}` | order_id | 6 | payment | order | delete |
| `inventory.events` | `InventoryEvent {reserved, reservation_failed, expired, commit_failed}` | order_id | 6 | inventory | order | delete |
| `stock.changes` | `StockChanged` | sku | 6 | inventory | catalog, channel-sync | **compact** |
| `product.catalog` | `ProductUpserted` | sku | 6 | inventory | catalog | **compact** |
| `stock.sync.dlq` | `DeadLetter` | sku | 3 | channel-sync | channel-sync (replay) | 14 дней |

Для всех топиков: `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all`, `unclean.leader.election=false`.

## Сага заказа

| Текущий статус | Событие | Новый статус | Что публикуется через outbox |
|---|---|---|---|
| PENDING | StockReserved | STOCK_RESERVED | `payment.commands: RequestPayment` |
| PENDING | StockReservationFailed | CANCELLED (OUT_OF_STOCK) | ничего, inventory уже откатил брони |
| PENDING или STOCK_RESERVED | ReservationExpired | CANCELLED (RESERVATION_EXPIRED) | `order.events: OrderCancelled` |
| STOCK_RESERVED | PaymentSucceeded | CONFIRMED | `order.events: OrderConfirmed` |
| STOCK_RESERVED | PaymentFailed | CANCELLED (PAYMENT_FAILED) | `order.events: OrderCancelled` |
| CANCELLED | PaymentSucceeded | CANCELLED, refund REQUESTED | `payment.commands: RequestRefund` |
| CANCELLED | StockReserved | без изменений | `order.events: OrderCancelled` |
| CONFIRMED | StockCommitFailed | CANCELLED (SOLD_OUT_AFTER_HOLD_EXPIRED) | `RequestRefund` и `OrderCancelled` |
| любой | PaymentRefunded | refund REFUNDED | ничего |
| остальное | | без изменений (дубль или опоздавшее событие) | ничего |

Код: `services/order-service/internal/saga/saga.go`, тесты рядом.

## Правила идемпотентности

| Consumer | Механизм |
|---|---|
| order-service | `inbox(event_id)` и смена статуса только из разрешённых состояний, всё в одной транзакции |
| inventory-service | первичный ключ `reservations(order_id, sku)` и статус брони (одно событие затрагивает несколько шардов) |
| payment-service | `inbox(event_id)` и первичный ключ `payments(order_id)`: заказ нельзя оплатить дважды |
| catalog-service | upsert, только если `version` события новее |
| marketplace-mock | хранит максимальную версию оффера, старые игнорирует |
| order-service REST | заголовок `Idempotency-Key` хранится в `idempotency_keys` вместе с хэшем тела |

## Эволюция схемы

| Правило | Зачем |
|---|---|
| Теги полей не переиспользуются и не перенумеровываются, тип поля не меняется | старые данные остаются читаемыми |
| Новое поле получает новый тег, например `StockChanged.warehouse = 7` | старые consumers его пропускают (forward), новые видят значение по умолчанию в старых сообщениях (backward) |
| Новый тип события это новый вариант `oneof` | старые consumers получают пустой payload и пропускают его |
| `make proto-breaking` запускает `cd contracts && buf breaking --against proto/baseline.binpb` | несовместимое изменение падает до коммита |

## REST API

Полный справочник с примерами есть в консоли на вкладке API. Краткий список:

| Сервис | Порт | Эндпоинты |
|---|---|---|
| order-service | 8081 | `POST /orders` (Idempotency-Key обязателен; 201 с `X-Write-LSN`, 200 повтор, 409 нет на складе, 422 тот же ключ с другим телом), `GET /orders/{id}?consistency=eventual\|ryw\|strong&minLsn=`, `GET /orders` (keyset), `GET /orders/{id}/history`, `GET /orders/stats`, `GET /admin/replication` |
| inventory-service | 8082, 8083 | `POST /products`, `GET /products/{sku}`, `GET /products?category=&attr=color:black`, `POST /products/{sku}/restock`, `GET /products/{sku}/movements`, `POST /pos/sales`, `GET /pos/audit/{sku}`, `GET /admin/shards`, `GET /admin/leader`, `POST /admin/expirer/stall`, `GET /admin/explain/{name}` |
| inventory gRPC | 9191, 9192 | `InventoryService.GetProducts(skus)` возвращает sku, название, цену, остаток, шард |
| payment-service | 8084 | `GET /payments/{orderId}`, `GET /accounts/{id}`, `GET /ledger/audit`, `GET\|POST /admin/chaos`, `POST /admin/write-skew-demo` |
| catalog-service | 8085 | `GET /catalog/products?q=&category=&minPrice=&maxPrice=&inStock=&attr.color=&sort=`, `GET /catalog/products/{sku}`, `GET /catalog/facets`, `GET /admin/replicaset` |
| channel-sync-service | 8086 | `POST /webhooks/kaspi/orders`, `GET /admin/breakers`, `POST /admin/dlq/replay` |
| marketplace-mock | 8087 | `PUT /channels/{ch}/offers/{sku}`, `GET /channels/{ch}/offers`, `POST /admin/outage`, `POST /simulate/kaspi-order` |
| console | 8090 | `GET /api/events` (SSE), `GET /api/kafka`, `GET /api/health`, прокси `/svc/{service}/...` |
