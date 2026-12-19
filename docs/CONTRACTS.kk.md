# Келісімшарттар: оқиғалар, API, кепілдіктер

[English](CONTRACTS.md) | [Русский](CONTRACTS.ru.md) | **Қазақша**

Дереккөздер: оқиғалар [`events.proto`](../contracts/proto/omnistock/events/v1/events.proto) ішінде, gRPC [`inventory.proto`](../contracts/proto/omnistock/inventory/v1/inventory.proto) ішінде, REST [`openapi.json`](../services/console/web/static/openapi.json) ішінде (оны консольдің API бетінде де қарауға болады).

## Мазмұны

- [Kafka хабарлама пішімі](#kafka-хабарлама-пішімі)
- [Топиктер](#топиктер)
- [Тапсырыс сагасы](#тапсырыс-сагасы)
- [Идемпотенттілік ережелері](#идемпотенттілік-ережелері)
- [Схема эволюциясы](#схема-эволюциясы)
- [REST API](#rest-api)

## Kafka хабарлама пішімі

| Бөлігі | Мазмұны |
|---|---|
| Value | Protocol Buffers, бинарлы. Әр топиктің өз envelope түрі бар; оқиғаның өзі `oneof payload` арқылы беріледі. |
| Key | сага топиктері үшін `order_id`, қалдық пен тауар топиктері үшін `sku`. Кілт партицияны таңдайды (Java клиентіндегідей murmur2), сондықтан бір тапсырыстың немесе бір тауардың оқиғалары жазылған ретімен оқылады. |
| Headers | `event-type` (мысалы `OrderEvent.created`), `content-type: application/x-protobuf` |
| EventMeta | әр оқиғада: `event_id` (UUID, қайталауды сүзу үшін), `occurred_at`, `producer` |
| Жеткізу | at-least-once: outbox relay және өңдеуден кейін offset commit. Әр consumer идемпотентті. |

## Топиктер

| Топик | Envelope | Кілт | Партициялар | Producer | Consumers | Саясат |
|---|---|---|---|---|---|---|
| `order.events` | `OrderEvent {created, confirmed, cancelled}` | order_id | 6 | order | inventory | delete |
| `payment.commands` | `PaymentCommand {request, refund}` | order_id | 6 | order | payment | delete |
| `payment.events` | `PaymentEvent {succeeded, failed, refunded}` | order_id | 6 | payment | order | delete |
| `inventory.events` | `InventoryEvent {reserved, reservation_failed, expired, commit_failed}` | order_id | 6 | inventory | order | delete |
| `stock.changes` | `StockChanged` | sku | 6 | inventory | catalog, channel-sync | **compact** |
| `product.catalog` | `ProductUpserted` | sku | 6 | inventory | catalog | **compact** |
| `stock.sync.dlq` | `DeadLetter` | sku | 3 | channel-sync | channel-sync (replay) | 14 күн |

Барлық топик үшін: `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all`, `unclean.leader.election=false`.

## Тапсырыс сагасы

| Қазіргі мәртебе | Оқиға | Жаңа мәртебе | outbox арқылы не жарияланады |
|---|---|---|---|
| PENDING | StockReserved | STOCK_RESERVED | `payment.commands: RequestPayment` |
| PENDING | StockReservationFailed | CANCELLED (OUT_OF_STOCK) | ештеңе, inventory брондарды өзі қайтарды |
| PENDING немесе STOCK_RESERVED | ReservationExpired | CANCELLED (RESERVATION_EXPIRED) | `order.events: OrderCancelled` |
| STOCK_RESERVED | PaymentSucceeded | CONFIRMED | `order.events: OrderConfirmed` |
| STOCK_RESERVED | PaymentFailed | CANCELLED (PAYMENT_FAILED) | `order.events: OrderCancelled` |
| CANCELLED | PaymentSucceeded | CANCELLED, refund REQUESTED | `payment.commands: RequestRefund` |
| CANCELLED | StockReserved | өзгеріссіз | `order.events: OrderCancelled` |
| CONFIRMED | StockCommitFailed | CANCELLED (SOLD_OUT_AFTER_HOLD_EXPIRED) | `RequestRefund` және `OrderCancelled` |
| кез келген | PaymentRefunded | refund REFUNDED | ештеңе |
| қалғандары | | өзгеріссіз (көшірме немесе кешіккен оқиға) | ештеңе |

Код: `services/order-service/internal/saga/saga.go`, тесттері қасында.

## Идемпотенттілік ережелері

| Consumer | Механизм |
|---|---|
| order-service | `inbox(event_id)` және мәртебе тек рұқсат етілген күйлерден ауысады, бәрі бір транзакцияда |
| inventory-service | `reservations(order_id, sku)` бастапқы кілті және бронь мәртебесі (бір оқиға бірнеше шардқа әсер етеді) |
| payment-service | `inbox(event_id)` және `payments(order_id)` бастапқы кілті: тапсырысты екі рет төлеу мүмкін емес |
| catalog-service | оқиғаның `version` жаңарақ болса ғана upsert |
| marketplace-mock | ұсыныстың ең үлкен нұсқасын сақтайды, ескілерін елемейді |
| order-service REST | `Idempotency-Key` тақырыбы дене хэшімен бірге `idempotency_keys` кестесінде сақталады |

## Схема эволюциясы

| Ереже | Не үшін |
|---|---|
| Өріс тегтері қайта қолданылмайды және нөмірі өзгертілмейді, өріс түрі өзгермейді | ескі деректер оқылатын күйде қалады |
| Жаңа өріс жаңа тег алады, мысалы `StockChanged.warehouse = 7` | ескі consumers оны өткізіп жібереді (forward), жаңалары ескі хабарламаларда әдепкі мәнді көреді (backward) |
| Жаңа оқиға түрі `oneof` ішіндегі жаңа нұсқа | ескі consumers бос payload алып, оны өткізіп жібереді |
| `make proto-breaking` `cd contracts && buf breaking --against proto/baseline.binpb` іске қосады | үйлесімсіз өзгеріс коммитке дейін құлайды |

## REST API

Мысалдары бар толық анықтама консольдің API бетінде. Қысқа тізім:

| Сервис | Порт | Эндпоинттер |
|---|---|---|
| order-service | 8081 | `POST /orders` (Idempotency-Key міндетті; 201 және `X-Write-LSN`, 200 қайталау, 409 қоймада жоқ, 422 сол кілт басқа денемен), `GET /orders/{id}?consistency=eventual\|ryw\|strong&minLsn=`, `GET /orders` (keyset), `GET /orders/{id}/history`, `GET /orders/stats`, `GET /admin/replication` |
| inventory-service | 8082, 8083 | `POST /products`, `GET /products/{sku}`, `GET /products?category=&attr=color:black`, `POST /products/{sku}/restock`, `GET /products/{sku}/movements`, `POST /pos/sales`, `GET /pos/audit/{sku}`, `GET /admin/shards`, `GET /admin/leader`, `POST /admin/expirer/stall`, `GET /admin/explain/{name}` |
| inventory gRPC | 9191, 9192 | `InventoryService.GetProducts(skus)` sku, атауы, бағасы, қалдығы, шардын қайтарады |
| payment-service | 8084 | `GET /payments/{orderId}`, `GET /accounts/{id}`, `GET /ledger/audit`, `GET\|POST /admin/chaos`, `POST /admin/write-skew-demo` |
| catalog-service | 8085 | `GET /catalog/products?q=&category=&minPrice=&maxPrice=&inStock=&attr.color=&sort=`, `GET /catalog/products/{sku}`, `GET /catalog/facets`, `GET /admin/replicaset` |
| channel-sync-service | 8086 | `POST /webhooks/kaspi/orders`, `GET /admin/breakers`, `POST /admin/dlq/replay` |
| marketplace-mock | 8087 | `PUT /channels/{ch}/offers/{sku}`, `GET /channels/{ch}/offers`, `POST /admin/outage`, `POST /simulate/kaspi-order` |
| console | 8090 | `GET /api/events` (SSE), `GET /api/kafka`, `GET /api/health`, `/svc/{service}/...` проксиі |
