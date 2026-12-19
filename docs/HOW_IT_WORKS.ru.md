# Как это работает

[README](README.ru.md) | [Контракты](CONTRACTS.ru.md)

## О чём проект

Магазин продаёт один и тот же товар на Kaspi, на своём сайте и на кассе. OmniStock принимает заказы отовсюду и ведёт общий остаток. Главное правило: нельзя продать больше, чем есть на складе, даже если все покупают одновременно или часть сервисов упала.

## Кто за что отвечает

| Сервис | Что делает | База | Читает из Kafka | Пишет в Kafka |
|---|---|---|---|---|
| order-service | принимает заказы и ведёт их до конца | PostgreSQL, primary и replica | `inventory.events`, `payment.events` | `order.events`, `payment.commands` |
| inventory-service | товары, остатки, брони | PostgreSQL, 2 шарда | `order.events` | `inventory.events`, `stock.changes`, `product.catalog` |
| payment-service | списывает и возвращает деньги | PostgreSQL | `payment.commands` | `payment.events` |
| catalog-service | поиск товаров | MongoDB | `product.catalog`, `stock.changes` | нет |
| channel-sync-service | отправляет остатки на площадки, принимает заказы Kaspi | нет | `stock.changes`, `stock.sync.dlq` | `stock.sync.dlq` |
| marketplace-mock | заменяет Kaspi и сайт | память | нет | нет |
| console | веб-страница | нет | все топики, только показывает | нет |

## Что происходит при заказе

`POST http://localhost:8081/orders` с заголовком `Idempotency-Key`:

1. order-service проверяет запрос. Если такой ключ уже был, возвращает старый заказ и новый не создаёт.
2. По gRPC спрашивает у inventory-service цену и остаток. Товара не хватает: ответ `409`.
3. Одной транзакцией пишет заказ и событие в таблицу `outbox`. Клиент сразу получает `201`, статус `PENDING`.
4. Событие `OrderCreated` уходит в Kafka, топик `order.events`.
5. inventory-service читает его, бронирует товар на 30 секунд и отвечает `StockReserved`. Статус `STOCK_RESERVED`.
6. order-service просит оплату через `payment.commands`.
7. payment-service списывает деньги и отвечает `PaymentSucceeded`. Статус `CONFIRMED`.
8. inventory-service переводит бронь в проданное. Новый остаток уходит в каталог и на площадки.

Если что-то пошло не так:

- Не хватило товара: заказ `CANCELLED`.
- Оплата не прошла: заказ `CANCELLED`, бронь снимается.
- Оплата не успела за 30 секунд: бронь снимается, заказ `CANCELLED`. Если деньги всё же списались, они возвращаются.

## Как работают Kafka и база

- **Отправка.** Сервис не пишет в Kafka напрямую. Он кладёт событие в таблицу `outbox` в той же транзакции, что и данные. Отдельный цикл читает таблицу и отправляет. Kafka лежит: события ждут в таблице.
- **Чтение.** Сервис отмечает сообщение прочитанным только после записи в базу. Упал раньше: получит его ещё раз.
- **Дубли.** order и payment хранят номера обработанных событий в таблице `inbox`. inventory смотрит на статус брони, каталог на версию товара.
- **Порядок.** Ключ сообщения это номер заказа или код товара, поэтому события одного заказа идут по порядку.

channel-sync-service базы не имеет и пишет неотправленные остатки сразу в `stock.sync.dlq`.

## Эндпоинты

### order-service, порт 8081

| Запрос | Что происходит |
|---|---|
| `POST /orders` | создаёт заказ, дальше шаги выше |
| `GET /orders/{id}` | читает заказ с реплики, с `consistency=strong` с primary |
| `GET /orders` | список с реплики, по страницам |
| `GET /orders/{id}/history` | как менялся статус заказа |
| `GET /orders/stats` | сколько заказов по каналам и статусам |
| `GET /admin/replication` | насколько реплика отстаёт |

### inventory-service, порты 8082 и 8083

| Запрос | Что происходит |
|---|---|
| `POST /products` | пишет товар в нужный шард, событие уходит в каталог |
| `GET /products/{sku}` | товар и точный остаток из одного шарда |
| `GET /products` | поиск сразу по всем шардам |
| `POST /products/{sku}/restock` | добавляет остаток, событие уходит в каталог и на площадки |
| `GET /products/{sku}/movements` | журнал изменений остатка |
| `POST /pos/sales` | продажа на кассе, остаток уменьшается сразу, без саги |
| `GET /pos/audit/{sku}` | проверяет, что не продали лишнего |
| `GET /admin/shards` | какой товар в каком шарде |
| `GET /admin/leader` | какой экземпляр сейчас главный |
| `POST /admin/expirer/stall` | «замораживает» главного, чтобы показать смену лидера |
| `GET /admin/explain/{name}` | план SQL-запроса |

### payment-service, порт 8084

| Запрос | Что происходит |
|---|---|
| `GET /payments/{orderId}` | оплата заказа |
| `GET /accounts/{id}` | баланс и последние операции клиента |
| `GET /ledger/audit` | проверяет, что все проводки сходятся в ноль |
| `GET /admin/chaos`, `POST /admin/chaos` | доля отказов карты и задержка банка |
| `POST /admin/write-skew-demo` | показывает, зачем нужен уровень SERIALIZABLE |

Платить через HTTP нельзя: оплата идёт только через Kafka.

### catalog-service, порт 8085

| Запрос | Что происходит |
|---|---|
| `GET /catalog/products` | поиск по тексту, цене, категории в MongoDB |
| `GET /catalog/products/{sku}` | один товар, остаток может отставать на доли секунды |
| `GET /catalog/facets` | счётчики для фильтров |
| `GET /admin/replicaset` | состояние узлов MongoDB |

### channel-sync-service, порт 8086

| Запрос | Что происходит |
|---|---|
| `POST /webhooks/kaspi/orders` | заказ от Kaspi превращается в `POST /orders`, повторы не создают второй заказ |
| `GET /admin/breakers` | какие площадки временно отключены из-за ошибок |
| `POST /admin/dlq/replay` | ещё раз отправляет остатки, которые не дошли |

### marketplace-mock, порт 8087

| Запрос | Что происходит |
|---|---|
| `PUT /channels/{ch}/offers/{sku}` | площадка получает новый остаток, старую версию пропускает |
| `GET /channels/{ch}/offers` | что сейчас видит площадка |
| `POST /admin/outage` | «роняет» площадку |
| `POST /simulate/kaspi-order` | шлёт один заказ несколько раз, как это делает Kaspi |

### console, порт 8090

| Запрос | Что происходит |
|---|---|
| `GET /api/events` | поток событий Kafka для страницы |
| `GET /api/kafka` | состояние брокеров |
| `GET /api/health` | какие сервисы живы |
| `/svc/{сервис}/...` | передаёт запрос нужному сервису |

У каждого сервиса есть `GET /healthz`: отвечает, что процесс жив.

## Настройки

У каждого сервиса свой файл `services/<имя>/.env.example`: адреса баз, Kafka, соседей, порты, время брони. Чтобы поменять значение, создайте рядом `.env` и впишите только нужные строки:

```
HOLD_TTL=60s
```

Потом `docker compose up -d`. Файл `.env` в git не попадает.

## Где искать код

Файлы, которые работают с Kafka, базой, gRPC или etcd, помечены в начале: `KAFKA:`, `DB:`, `GRPC:`, `ETCD:`. Найти все:

```
git grep -nE "// (KAFKA|DB|GRPC|ETCD):"
```

| Что | Где внутри сервиса |
|---|---|
| подключение к Kafka | `internal/kafkax` |
| отправка событий | `internal/outbox` |
| защита от дублей | `internal/inbox` |
| подключение к PostgreSQL | `internal/pgxx` |
| запросы | `internal/store`, `internal/ledger`, `internal/catalog` |
| таблицы | `schema.sql` |
| шаги заказа | `services/order-service/internal/saga/saga.go` |
