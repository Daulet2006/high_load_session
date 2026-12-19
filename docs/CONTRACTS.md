# Contracts: events, API, guarantees

**English** | [Русский](CONTRACTS.ru.md) | [Қазақша](CONTRACTS.kk.md)

Sources: events in [`events.proto`](../contracts/proto/omnistock/events/v1/events.proto), gRPC in [`inventory.proto`](../contracts/proto/omnistock/inventory/v1/inventory.proto), REST in [`openapi.json`](../services/console/web/static/openapi.json) (also browsable in the console, tab API).

## Contents

- [Kafka message format](#kafka-message-format)
- [Topics](#topics)
- [Order saga](#order-saga)
- [Idempotency rules](#idempotency-rules)
- [Schema evolution](#schema-evolution)
- [REST API](#rest-api)

## Kafka message format

| Part | Content |
|---|---|
| Value | Protocol Buffers, binary. Each topic has its envelope type; the event itself is a `oneof payload`. |
| Key | `order_id` for saga topics, `sku` for stock and product topics. The key picks the partition (murmur2, as in the Java client), so events of one order or one product are read in write order. |
| Headers | `event-type` (for example `OrderEvent.created`), `content-type: application/x-protobuf` |
| EventMeta | in every event: `event_id` (UUID, for dedup), `occurred_at`, `producer` |
| Delivery | at-least-once: outbox relay plus offset commit after processing. Every consumer is idempotent. |

## Topics

| Topic | Envelope | Key | Partitions | Producer | Consumers | Policy |
|---|---|---|---|---|---|---|
| `order.events` | `OrderEvent {created, confirmed, cancelled}` | order_id | 6 | order | inventory | delete |
| `payment.commands` | `PaymentCommand {request, refund}` | order_id | 6 | order | payment | delete |
| `payment.events` | `PaymentEvent {succeeded, failed, refunded}` | order_id | 6 | payment | order | delete |
| `inventory.events` | `InventoryEvent {reserved, reservation_failed, expired, commit_failed}` | order_id | 6 | inventory | order | delete |
| `stock.changes` | `StockChanged` | sku | 6 | inventory | catalog, channel-sync | **compact** |
| `product.catalog` | `ProductUpserted` | sku | 6 | inventory | catalog | **compact** |
| `stock.sync.dlq` | `DeadLetter` | sku | 3 | channel-sync | channel-sync (replay) | 14 days |

Every topic: `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all`, `unclean.leader.election=false`.

## Order saga

| Status now | Event | New status | Published through the outbox |
|---|---|---|---|
| PENDING | StockReserved | STOCK_RESERVED | `payment.commands: RequestPayment` |
| PENDING | StockReservationFailed | CANCELLED (OUT_OF_STOCK) | nothing, inventory already rolled back |
| PENDING or STOCK_RESERVED | ReservationExpired | CANCELLED (RESERVATION_EXPIRED) | `order.events: OrderCancelled` |
| STOCK_RESERVED | PaymentSucceeded | CONFIRMED | `order.events: OrderConfirmed` |
| STOCK_RESERVED | PaymentFailed | CANCELLED (PAYMENT_FAILED) | `order.events: OrderCancelled` |
| CANCELLED | PaymentSucceeded | CANCELLED, refund REQUESTED | `payment.commands: RequestRefund` |
| CANCELLED | StockReserved | no change | `order.events: OrderCancelled` |
| CONFIRMED | StockCommitFailed | CANCELLED (SOLD_OUT_AFTER_HOLD_EXPIRED) | `RequestRefund` and `OrderCancelled` |
| any | PaymentRefunded | refund REFUNDED | nothing |
| anything else | | no change (duplicate or late event) | nothing |

Code: `services/order-service/internal/saga/saga.go`, tests next to it.

## Idempotency rules

| Consumer | Mechanism |
|---|---|
| order-service | `inbox(event_id)` plus status changes only from allowed states, in one transaction |
| inventory-service | primary key `reservations(order_id, sku)` plus hold status (one event touches several shards) |
| payment-service | `inbox(event_id)` plus primary key `payments(order_id)`: an order is never paid twice |
| catalog-service | upsert only when the event `version` is newer |
| marketplace-mock | keeps the highest offer version, ignores older ones |
| order-service REST | `Idempotency-Key` header stored in `idempotency_keys` with a hash of the body |

## Schema evolution

| Rule | Why |
|---|---|
| Field tags are never reused or renumbered, field types never change | old data stays readable |
| A new field gets a new tag, for example `StockChanged.warehouse = 7` | old consumers skip it (forward), new ones see a default in old messages (backward) |
| A new event type is a new `oneof` variant | old consumers get an empty payload and skip it |
| `make proto-breaking` runs `cd contracts && buf breaking --against proto/baseline.binpb` | an incompatible change fails before it is committed |

## REST API

The full reference with examples is in the console, tab API. Short list:

| Service | Port | Endpoints |
|---|---|---|
| order-service | 8081 | `POST /orders` (Idempotency-Key required; 201 with `X-Write-LSN`, 200 replay, 409 out of stock, 422 same key with another body), `GET /orders/{id}?consistency=eventual\|ryw\|strong&minLsn=`, `GET /orders` (keyset), `GET /orders/{id}/history`, `GET /orders/stats`, `GET /admin/replication` |
| inventory-service | 8082, 8083 | `POST /products`, `GET /products/{sku}`, `GET /products?category=&attr=color:black`, `POST /products/{sku}/restock`, `GET /products/{sku}/movements`, `POST /pos/sales`, `GET /pos/audit/{sku}`, `GET /admin/shards`, `GET /admin/leader`, `POST /admin/expirer/stall`, `GET /admin/explain/{name}` |
| inventory gRPC | 9191, 9192 | `InventoryService.GetProducts(skus)` returns sku, name, price, available, shard |
| payment-service | 8084 | `GET /payments/{orderId}`, `GET /accounts/{id}`, `GET /ledger/audit`, `GET\|POST /admin/chaos`, `POST /admin/write-skew-demo` |
| catalog-service | 8085 | `GET /catalog/products?q=&category=&minPrice=&maxPrice=&inStock=&attr.color=&sort=`, `GET /catalog/products/{sku}`, `GET /catalog/facets`, `GET /admin/replicaset` |
| channel-sync-service | 8086 | `POST /webhooks/kaspi/orders`, `GET /admin/breakers`, `POST /admin/dlq/replay` |
| marketplace-mock | 8087 | `PUT /channels/{ch}/offers/{sku}`, `GET /channels/{ch}/offers`, `POST /admin/outage`, `POST /simulate/kaspi-order` |
| console | 8090 | `GET /api/events` (SSE), `GET /api/kafka`, `GET /api/health`, proxy `/svc/{service}/...` |
