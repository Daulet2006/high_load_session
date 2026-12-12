# Контракты: события, API, гарантии

Исходник событий: [`proto/omnistock/events/v1/events.proto`](../proto/omnistock/events/v1/events.proto), gRPC: [`proto/omnistock/inventory/v1/inventory.proto`](../proto/omnistock/inventory/v1/inventory.proto).

## Формат сообщений Kafka

- **Value**: Protocol Buffers (binary). У каждого топика свой envelope-тип. Конкретное событие задаётся через `oneof payload`.
- **Key**: `order_id` для топиков саги, `sku` для топиков остатков и товаров. Ключ определяет партицию (murmur2, как у Java-клиента), поэтому события одного заказа или одного товара читаются в том порядке, в каком были записаны.
- **Headers**: `event-type` (например `OrderEvent.created`) и `content-type: application/x-protobuf`.
- **EventMeta** в каждом событии: `event_id` (UUID, для дедупликации), `occurred_at`, `producer`.
- **Гарантия доставки**: at-least-once (outbox relay + commit offset после обработки). Каждый consumer идемпотентен.

## Топики

| Топик | Envelope | Ключ | Партиции | Producer | Consumers | Политика |
|---|---|---|---|---|---|---|
| `order.events` | `OrderEvent {created, confirmed, cancelled}` | order_id | 6 | order-service | inventory-service | delete, RF 3 |
| `payment.commands` | `PaymentCommand {request, refund}` | order_id | 6 | order-service | payment-service | delete, RF 3 |
| `payment.events` | `PaymentEvent {succeeded, failed, refunded}` | order_id | 6 | payment-service | order-service | delete, RF 3 |
| `inventory.events` | `InventoryEvent {reserved, reservation_failed, expired, commit_failed}` | order_id | 6 | inventory-service | order-service | delete, RF 3 |
| `stock.changes` | `StockChanged` | sku | 6 | inventory-service | catalog-service, channel-sync-service | **compact**, RF 3 |
| `product.catalog` | `ProductUpserted` | sku | 6 | inventory-service | catalog-service | **compact**, RF 3 |
| `stock.sync.dlq` | `DeadLetter` | sku | 3 | channel-sync-service | channel-sync (replay) | retention 14 d |

Все топики: `replication.factor=3`, `min.insync.replicas=2`, producer `acks=all`, `unclean.leader.election=false`.

## Сага заказа

| Текущий статус | Событие | Новый статус | Что публикуется (outbox) |
|---|---|---|---|
| PENDING | StockReserved | STOCK_RESERVED | `payment.commands: RequestPayment` |
| PENDING | StockReservationFailed | CANCELLED (OUT_OF_STOCK) | нет (inventory уже сам откатил частичные брони) |
| PENDING / STOCK_RESERVED | ReservationExpired | CANCELLED (RESERVATION_EXPIRED) | `order.events: OrderCancelled` (снять брони на других шардах) |
| STOCK_RESERVED | PaymentSucceeded | CONFIRMED | `order.events: OrderConfirmed` |
| STOCK_RESERVED | PaymentFailed | CANCELLED (PAYMENT_FAILED) | `order.events: OrderCancelled` |
| CANCELLED | PaymentSucceeded | CANCELLED, refund REQUESTED | `payment.commands: RequestRefund` |
| CANCELLED | StockReserved | нет | `order.events: OrderCancelled` |
| CONFIRMED | StockCommitFailed | CANCELLED (SOLD_OUT_AFTER_HOLD_EXPIRED) | `RequestRefund` + `OrderCancelled` |
| любой | PaymentRefunded | refund REFUNDED | нет |
| остальные комбинации | | без изменений (дубликат или запоздавшее событие) | нет |

Код: `services/order-service/internal/saga/saga.go`, тесты рядом.

## Правила идемпотентности

| Consumer | Механизм |
|---|---|
| order-service | таблица `inbox(event_id)` + переходы статусов только из разрешённых состояний, всё в одной транзакции |
| inventory-service | PK `reservations(order_id, sku)` + статус брони (событие затрагивает несколько шардов, поэтому inbox в одной БД не подходит) |
| payment-service | `inbox(event_id)` + PK `payments(order_id)`: заказ не может быть оплачен дважды |
| catalog-service | upsert только если `version` в событии больше сохранённой |
| marketplace-mock | хранит максимальную версию оффера, старые игнорирует |
| order-service REST | заголовок `Idempotency-Key` → таблица `idempotency_keys` (+ hash тела запроса) |

## Эволюция схемы

- Теги полей никогда не переиспользуются и не перенумеровываются, тип поля не меняется.
- Новое поле получает новый тег. Старые consumers пропускают его (forward compatibility), новые видят значение по умолчанию в старых сообщениях (backward compatibility). Пример: `StockChanged.warehouse = 7`.
- Новый вид события добавляется как новый вариант `oneof`. Старые consumers получают пустой payload и пропускают сообщение (`default: return nil`).
- `make proto-breaking` (`buf breaking --against proto/baseline.binpb`) не даст закоммитить несовместимое изменение.

## REST API

### order-service :8081
| Метод | Путь | Описание |
|---|---|---|
| POST | `/orders` | заголовок `Idempotency-Key` обязателен. Body: `{"channel":"KASPI\|SITE\|POS","customer":"...","items":[{"sku":"...","qty":1}]}`. Ответы: 201 + `X-Write-LSN`; 200 + `Idempotent-Replayed: true` (повтор); 409 (нет на складе); 422 (тот же ключ с другим телом) |
| GET | `/orders/{id}?consistency=eventual\|ryw\|strong&minLsn=` | чтение с реплики или primary; заголовок `X-Served-By` |
| GET | `/orders?status=&customer=&channel=&limit=&cursor=` | keyset-пагинация, читает с реплики |
| GET | `/orders/{id}/history` | таймлайн саги |
| GET | `/orders/stats` | `GROUP BY ROLLUP(channel, status)` на реплике |
| GET | `/admin/replication` | `pg_stat_replication`, LSN, лаг |

### inventory-service :8082 / :8083
| Метод | Путь | Описание |
|---|---|---|
| POST | `/products` | `{"sku","name","category","priceKzt","attributes":{},"initialStock"}` |
| GET | `/products/{sku}` | товар + остаток + номер шарда |
| GET | `/products?category=&attr=color:black,brand:Apple` | scatter/gather по шардам, JSONB `@>` (GIN) |
| POST | `/products/{sku}/restock` | `{"qty":10}` |
| GET | `/products/{sku}/movements` | журнал из партиционированной таблицы (с именем партиции) |
| POST | `/pos/sales` | `{"sku","qty","mode":"naive\|atomic\|for_update\|serializable"}` |
| GET | `/pos/audit/{sku}` | проверка инвариантов: oversold, lost updates |
| GET | `/admin/shards?sku=` | карта бакетов и шард для sku |
| GET | `/admin/leader` | статус выборов и fencing-токены в шардах |
| POST | `/admin/expirer/stall?seconds=12` | симуляция «замёрзшего» лидера |
| GET | `/admin/explain/{expiry\|attributes\|category\|movements\|by-sku}?noseqscan=1` | `EXPLAIN (ANALYZE, BUFFERS)` |

gRPC `:9090`: `InventoryService.GetProducts(skus) → [sku, name, price_kzt, available, shard]`.

### payment-service :8084
`GET /payments/{orderId}`, `GET /accounts/{id}`, `GET /ledger/audit`, `GET|POST /admin/chaos {"failRate":0..1,"delayMs":0}`, `POST /admin/write-skew-demo?isolation=read_committed|serializable&parallel=20&balance=1000&amount=100`.

### catalog-service :8085
`GET /catalog/products?q=&category=&minPrice=&maxPrice=&inStock=true&attr.color=black&sort=price|-price`, `GET /catalog/products/{sku}`, `GET /catalog/facets?category=`, `GET /admin/replicaset`.

### channel-sync-service :8086
`POST /webhooks/kaspi/orders {"orderCode","customer","items"}`, `GET /admin/breakers`, `POST /admin/dlq/replay`.

### marketplace-mock :8087
`PUT /channels/{ch}/offers/{sku}`, `GET /channels/{ch}/offers`, `POST /admin/outage {"channel":"kaspi","down":true}`, `POST /simulate/kaspi-order {"customer","items","duplicates":5}`.
