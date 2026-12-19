# OmniStock

[English](../README.md) | **Русский** | [Қазақша](README.kk.md)

Заказы и складские остатки для магазина, который одновременно продаёт один и тот же товар в Kaspi, на своём сайте и в офлайн-кассе (POS).

Главное правило: **никогда не продать больше, чем есть на складе**, даже если заказы из всех каналов приходят разом, сервисы падают, а сообщения дублируются или приходят не по порядку.

Проект собран как рабочий продукт, из которого может вырасти SaaS для магазинов с несколькими каналами продаж. Заодно он на практике покрывает все темы курса Data-Intensive Applications.

![architecture](architecture.png)

## Содержание

- [Быстрый старт](#быстрый-старт)
- [Веб-консоль](#веб-консоль)
- [Сценарии отказов](#сценарии-отказов)
- [Нагрузочные тесты](#нагрузочные-тесты)
- [Сервисы](#сервисы)
- [Темы курса в коде](#темы-курса-в-коде)
- [Измеренные результаты](#измеренные-результаты)
- [Структура репозитория](#структура-репозитория)
- [Архитектурные решения](#архитектурные-решения)
- [Другие документы](#другие-документы)

## Быстрый старт

Нужен только Docker Desktop (не меньше 6 GB RAM для Docker) и оболочка, которая уже есть в ОС. Go 1.27 нужен только для тестов.

|  | Windows: cmd / PowerShell 5 | macOS (zsh) / Linux (bash) |
|---|---|---|
| Собрать, запустить, заполнить 14 товаров, открыть консоль | `start.cmd` | `./start.sh` |
| Пошаговое демо (`-NoPause`, `-From 5`) | `scripts\run.cmd demo` | `./scripts/run.sh demo` |
| Сценарий отказа (список: `scripts\run.cmd` без аргументов) | `scripts\run.cmd chaos\leader-failover` | `./scripts/run.sh chaos/leader-failover` |

В PowerShell пишите `.\start.cmd`. Первая сборка 3-5 мин (24 контейнера). Консоль: **http://localhost:8090**. `scripts/run.sh` запускает те же PowerShell-скрипты в небольшом контейнере, ничего дополнительно ставить не нужно.

| Команда | Что делает |
|---|---|
| `docker compose logs -f order-service` | логи саги: `[PRODUCED]`, `[CONSUMED]`, `[SAGA]` |
| `docker compose --profile tools up -d kafka-ui` | необязательный Kafka UI на :8080 (по умолчанию не запускается, это тяжёлая JVM) |
| `docker compose down -v` | остановить и удалить все данные |

В простое стек занимает около 0.25 ядра CPU и меньше 2 GB RAM (до настройки: 2 ядра, 2.9 GB): health checks часто идут только при старте контейнеров, Kafka работает на облегчённой JVM, outbox relay просыпается по `NOTIFY` из PostgreSQL вместо постоянного опроса.

## Веб-консоль

http://localhost:8090, сервис `console`. Внешних зависимостей нет, работает офлайн. Интерфейс на английском, русском и казахском (`?lang=ru`, `?lang=kk`), есть светлая и тёмная тема. Клавиши 1, 2, 3 переключают вкладки.

| Вкладка | Что видно |
|---|---|
| **Живой поток** | Сервисы и топики Kafka. Каждое настоящее событие движется по схеме. Кнопки сценариев: заказ, отказ карты, вебхук Kaspi 5 раз, распродажа, пополнение, сбой Kaspi и DLQ. Для последнего заказа: пошаговая диаграмма последовательности с реальным временем (покупатель ждёт только первый ответ, остальное идёт через Kafka), история статусов, остаток в PostgreSQL, MongoDB и Kaspi. Клик по сервису открывает его API. |
| **API** | Справочник OpenAPI 3 по всем 37 эндпоинтам ([`openapi.json`](../services/console/web/static/openapi.json)). Для каждого: что происходит внутри, какие события публикуются, форма запроса, ответ с заголовками, события Kafka после запроса и готовый `curl`. |
| **Кластер** | Брокеры Kafka с лидерами партиций и ISR, лидер inventory и fencing token (кнопка заморозки), репликация PostgreSQL, MongoDB replica set, circuit breakers, настройки отказов платежей, остатки и их копии, карта шардов, статистика ROLLUP. |

Прямые ссылки: `http://localhost:8090/#api`, `#cluster`.

## Сценарии отказов

Каждый скрипт самодостаточный и идёт около минуты. Запуск: `scripts\run.cmd chaos\<имя>` (Windows) или `./scripts/run.sh chaos/<имя>` (macOS, Linux).

| Скрипт | Что показывает |
|---|---|
| `scripts/chaos/kafka-broker-down.ps1` | 1 брокер упал: запись идёт. 2 упали: Kafka отказывает в записи, события ждут в outbox и доходят после восстановления. |
| `scripts/chaos/leader-failover.ps1` | etcd выбирает нового лидера примерно за 3 c. Замороженного старого лидера база отклоняет (fencing token). |
| `scripts/chaos/mongo-failover.ps1` | `docker kill` primary MongoDB: новый primary примерно за 10 c, каталог продолжает работать. |
| `scripts/chaos/replica-lag.ps1` | реплика отстаёт на 5 c: eventual-чтение не видит заказ, read-your-writes (по WAL LSN) видит. |
| `scripts/chaos/sync-replication.ps1` | синхронная репликация: реплика упала, COMMIT блокируется (CAP на практике). |
| `scripts/chaos/marketplace-outage.ps1` | Kaspi недоступен: retry с jitter, breaker OPEN, DLQ, переотправка. |
| `scripts/chaos/late-payment.ps1` | payment-service лежит, бронь истекает, заказ отменён, поздняя оплата возвращается. |
| `scripts/chaos/consumer-down.ps1` | consumer остановлен, lag в Kafka растёт, после старта дочитывает и ничего не теряет. |

## Нагрузочные тесты

k6 запускается в Docker, ставить ничего не нужно.

```powershell
make race MODE=naive    # гонка на кассе с потерянными обновлениями
make race MODE=atomic   # та же гонка, перепродажи нет
make flash              # 1000 покупателей, 50 единиц, через всю сагу
```

## Сервисы

| Сервис | Задача | Хранилище | Порт хоста |
|---|---|---|---|
| **order-service** | принимает заказы из всех каналов, ведёт сагу, идемпотентность | PostgreSQL primary `:5441` + реплика `:5446` | 8081 |
| **inventory-service ×2** | товары и остатки, брони, gRPC, истечение броней (только лидер) | PostgreSQL, 2 шарда `:5443`, `:5444` | 8082, 8083 (gRPC 9191, 9192) |
| **payment-service** | имитация платёжного провайдера, ledger с двойной записью, возвраты | PostgreSQL `:5445` | 8084 |
| **catalog-service** | CQRS-модель для чтения: поиск, фильтры, фасеты | MongoDB replica set ×3 `:27021-27023` | 8085 |
| **channel-sync-service** | рассылает остатки в маркетплейсы, принимает вебхуки Kaspi | без состояния | 8086 |
| **marketplace-mock** | заглушка Kaspi и сайта: API офферов, сбои, дубли вебхуков | в памяти | 8087 |
| **console** | веб-консоль: живой поток Kafka (SSE), OpenAPI, состояние кластера | нет | 8090 |
| Kafka ×3 (KRaft) | шина событий | лог | 29092-29094 |
| etcd ×3 | консенсус: выбор лидера, fencing | Raft-лог | 2379 |
| Kafka UI (необязательно, `--profile tools`) | топики, партиции, consumer lag | нет | 8080 |

Каждый сервис — отдельный Go-модуль со своим `go.mod`, `Dockerfile`, `.dockerignore` и `.gitignore`. Общего кода между сервисами нет: каждый хранит свою копию в `internal/`. Контракты лежат в `contracts/`, а `make proto` записывает сгенерированный код в каждый сервис. Настройки лежат в `services/<имя>/.env.example`; чтобы поменять, впишите те же ключи в `.env` рядом.

## Темы курса в коде

| Тема (баллы) | Как сделано | Где смотреть |
|---|---|---|
| **Архитектура** (10) | своя база у каждого сервиса; синхронно REST и gRPC, асинхронно Kafka; надёжность, масштабируемость, сопровождаемость | `docker-compose.yml`, `services/*/main.go` |
| **Модели данных, запросы, хранение** (15) | реляционная модель с JSONB-атрибутами; документы в MongoDB; индексы B-tree, GIN, partial, text, wildcard; keyset-пагинация, `GROUP BY ROLLUP`, `$facet`; `EXPLAIN ANALYZE` через API | `services/*/internal/**/schema.sql`, `services/catalog-service/internal/catalog/catalog.go` |
| **Кодирование** (5) | Protobuf для событий и gRPC, JSON на REST; envelope с `oneof`; эволюция схемы; `buf breaking` | `contracts/proto/`, `contracts/encbench`, `contracts/encbench/compat_test.go` |
| **Репликация и партиционирование** (10) | потоковая репликация PG (асинхронная и синхронная), MongoDB replica set, Kafka RF 3; хэш-шардинг через 16 бакетов; RANGE-партиции по месяцам; партиции Kafka по ключу | `deploy/postgres/*`, `services/inventory-service/internal/shard/router.go` |
| **Транзакции и консистентность** (15) | ACID с outbox; атомарный условный UPDATE; `FOR UPDATE`; SERIALIZABLE против write skew; сага вместо 2PC; Idempotency-Key, inbox; read-your-writes по LSN | `services/inventory-service/internal/store/store.go`, `services/payment-service/internal/ledger/ledger.go`, `services/order-service/internal/saga/saga.go` |
| **Распределённые системы** (10) | таймауты, retry с backoff и jitter, circuit breaker, DLQ, graceful shutdown, health checks, зомби-лидер и fencing, версии вместо часов | `services/channel-sync-service/internal/retry`, `services/channel-sync-service/internal/breaker`, `services/channel-sync-service`, `scripts/chaos/*` |
| **Консистентность и консенсус** | выбор лидера в etcd (Raft) с fencing; Kafka KRaft; выборы в MongoDB; сильная консистентность остатка против eventual у каталога | `services/inventory-service/internal/election/election.go`, `runExpirer` в `services/inventory-service/main.go` |
| **Событийная архитектура** (15) | оркестрируемая сага на 4 топиках, at-least-once с идемпотентными consumers, порядок по ключу, compacted-топики, DLQ, consumer groups | `services/order-service/internal/kafkax`, `services/order-service/internal/outbox`, `services/order-service/internal/inbox`, `services/*/internal/messaging` |

## Измеренные результаты

Локальный запуск на Docker Desktop.

| Эксперимент | Результат |
|---|---|
| Касса: 300 параллельных продаж, остаток 50, `naive` read-modify-write | продано **300** (перепродажа 250, около 285 потерянных обновлений) |
| То же с `atomic`, `for_update`, `serializable` | продано ровно **50** |
| Ledger: 20 параллельных списаний по 100 с 1000 | READ COMMITTED: баланс **-900** (write skew); SERIALIZABLE: баланс 0 |
| Распродажа: 1000 заказов через сагу, остаток 50 | принято около 950, **ровно 50 CONFIRMED**, `available = 0` |
| Сага от начала до конца | около 0.3 c |
| Падение лидера inventory (lease TTL 5 c) | новый лидер примерно через 3 c |
| `docker kill` primary MongoDB | новый primary примерно через 10 c |
| OrderCreated: JSON против Protobuf | 379 B против 185 B, примерно в 2 раза быстрее |

## Структура репозитория

```
contracts/              .proto-контракты, конфиг buf, baseline для buf breaking
  encbench/             JSON против Protobuf, эволюция схемы
services/               каждый сервис — отдельный проект
  order-service/        internal/{saga,service,store,api,messaging,invclient}
  inventory-service/    internal/{shard,store,service,api,messaging}
  payment-service/      internal/{ledger,api}
  catalog-service/      internal/catalog
  channel-sync-service/ internal/sync
  marketplace-mock/
  console/              internal/live (чтение Kafka, SSE), web/static (HTML, JS, i18n, openapi.json)
deploy/                 репликация postgres, rs.initiate для mongo, топики kafka
scripts/                run.cmd, run.sh, demo.ps1, seed.ps1, chaos/*.ps1, products/
  loadtest/             k6: pos-race.js, flash-sale.js
docs/                   архитектура, контракты, шпаргалка к защите
```

Схемы баз: `schema.sql` в order, inventory и payment; общие таблицы в `services/order-service/internal/outbox/outbox.go` и `services/order-service/internal/inbox/inbox.go`; индексы MongoDB в `ensureIndexes` файла `services/catalog-service/internal/catalog/catalog.go`.

## Архитектурные решения

| Решение | Зачем | Цена |
|---|---|---|
| Своя база у каждого сервиса | сервисы деплоятся, масштабируются и падают независимо | нет межсервисных JOIN и транзакций, поэтому нужна сага |
| Inventory единственный источник правды по остатку | gRPC-проверка в order только быстрый фильтр; решает один атомарный `UPDATE ... WHERE available >= qty` | на распродаже API принимает больше заказов, чем подтверждается |
| Transactional outbox | изменение и событие сохраняются одной транзакцией; если Kafka лежит, события ждут; relay просыпается по `NOTIFY` при COMMIT | отдельный relay и лишняя таблица |
| At-least-once плюс идемпотентность | дубли гасят `inbox`, первичные ключи, версии и Idempotency-Key | каждый consumer нужно писать аккуратно |
| Оркестрируемая сага, а не 2PC | нет блокировок между сервисами и зависшего координатора | промежуточные состояния видны, нужны компенсации |
| Хэш-шардинг через виртуальные бакеты | ровное распределение; новый шард забирает целые бакеты | запросы не по артикулу идут во все шарды |
| Лидер через etcd с fencing | брони снимает ровно один экземпляр; база отклоняет зомби-лидера | ещё один кластер в эксплуатации |
| CQRS-каталог в MongoDB | запись нормализована и шардирована, чтение с полнотекстовым поиском и фасетами | чтение eventually consistent |

## Другие документы

| Документ | English | Русский | Қазақша |
|---|---|---|---|
| Как это работает, все эндпоинты | | [HOW_IT_WORKS.ru.md](HOW_IT_WORKS.ru.md) | |
| Контракты событий и API | [CONTRACTS.md](CONTRACTS.md) | [CONTRACTS.ru.md](CONTRACTS.ru.md) | [CONTRACTS.kk.md](CONTRACTS.kk.md) |
| Шпаргалка к защите | [DEFENSE.md](DEFENSE.md) | [DEFENSE.ru.md](DEFENSE.ru.md) | [DEFENSE.kk.md](DEFENSE.kk.md) |
| Диаграмма архитектуры | [architecture.svg](architecture.svg) | | |
