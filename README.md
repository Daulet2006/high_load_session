# OmniStock

**English** | [Русский](docs/README.ru.md) | [Қазақша](docs/README.kk.md)

Orders and stock for a shop that sells the same goods on Kaspi, on its own website and at an offline till (POS) at the same time.

The main rule: **never sell more than is in stock**, even when orders from all channels arrive at once, services crash, and messages come twice or out of order.

The project is a working product that can grow into a SaaS for multichannel shops. It also covers every topic of the Data-Intensive Applications course in practice.

![architecture](docs/architecture.png)

## Contents

- [Quick start](#quick-start)
- [Web console](#web-console)
- [Failure scenarios](#failure-scenarios)
- [Load tests](#load-tests)
- [Services](#services)
- [Course topics in the code](#course-topics-in-the-code)
- [Measured results](#measured-results)
- [Repository layout](#repository-layout)
- [Design decisions](#design-decisions)
- [Other documents](#other-documents)

## Quick start

You need only Docker Desktop (at least 6 GB RAM for Docker) and the shell that comes with your OS. Go 1.27 is only needed for tests.

|  | Windows: cmd / PowerShell 5 | macOS (zsh) / Linux (bash) |
|---|---|---|
| Build, start, seed 14 products, open the console | `start.cmd` | `./start.sh` |
| Step by step demo (`-NoPause`, `-From 5`) | `scripts\run.cmd demo` | `./scripts/run.sh demo` |
| Failure scenario (list: `scripts\run.cmd` without arguments) | `scripts\run.cmd chaos\leader-failover` | `./scripts/run.sh chaos/leader-failover` |

In PowerShell write `.\start.cmd`. The first build takes 3-5 min (24 containers). The console is at **http://localhost:8090**. `scripts/run.sh` runs the same PowerShell scripts in a small container, so nothing else has to be installed.

| Command | What it does |
|---|---|
| `docker compose logs -f order-service` | saga logs: `[PRODUCED]`, `[CONSUMED]`, `[SAGA]` |
| `docker compose --profile tools up -d kafka-ui` | optional Kafka UI on :8080 (not started by default, it is a heavy JVM) |
| `docker compose down -v` | stop and delete all data |

Idle, the stack uses about 0.25 CPU core and under 2 GB RAM (before tuning: 2 cores, 2.9 GB): health checks run often only while containers start, Kafka runs a light JVM, outbox relays wake on PostgreSQL `NOTIFY` instead of polling.

## Web console

http://localhost:8090, service `console`. It has no outside dependencies and works offline. The interface is in English, Russian and Kazakh (`?lang=ru`, `?lang=kk`), with a light and a dark theme. Keys 1, 2, 3 switch tabs.

| Tab | What you see |
|---|---|
| **Live flow** | Services and Kafka topics. Every real event moves across the diagram. Scenario buttons: order, declined card, Kaspi webhook sent 5 times, flash sale, restock, Kaspi outage and dead letters. For the last order: a step by step sequence diagram with real times (the customer waits only for the first answer, the rest runs through Kafka), status history, stock in PostgreSQL, MongoDB and Kaspi. Click a service to open its API. |
| **API** | OpenAPI 3 reference for all 37 endpoints ([`openapi.json`](services/console/web/static/openapi.json)). For each: what happens inside, which events are published, a request form, the response with headers, the Kafka events that followed, and a ready `curl`. |
| **Cluster** | Kafka brokers with partition leaders and ISR, inventory leader and fencing token (freeze button), PostgreSQL replication, MongoDB replica set, circuit breakers, payment failure settings, stock and its copies, shard map, ROLLUP stats. |

Direct links: `http://localhost:8090/#api`, `#cluster`.

## Failure scenarios

Each script is self-contained and takes about a minute. Run it with `scripts\run.cmd chaos\<name>` (Windows) or `./scripts/run.sh chaos/<name>` (macOS, Linux).

| Script | What it shows |
|---|---|
| `scripts/chaos/kafka-broker-down.ps1` | 1 broker down: writes go on. 2 down: Kafka refuses writes, events wait in the outbox and arrive after recovery. |
| `scripts/chaos/leader-failover.ps1` | etcd elects a new leader in about 3 s. A frozen old leader is rejected by the database (fencing token). |
| `scripts/chaos/mongo-failover.ps1` | `docker kill` of the MongoDB primary: new primary in about 10 s, catalog keeps working. |
| `scripts/chaos/replica-lag.ps1` | replica 5 s behind: an eventual read misses the order, read-your-writes (by WAL LSN) finds it. |
| `scripts/chaos/sync-replication.ps1` | synchronous replication: replica down, so COMMIT blocks (CAP in practice). |
| `scripts/chaos/marketplace-outage.ps1` | Kaspi down: retry with jitter, breaker OPEN, dead letter topic, replay. |
| `scripts/chaos/late-payment.ps1` | payment-service down, the hold expires, the order is cancelled, the late payment is refunded. |
| `scripts/chaos/consumer-down.ps1` | consumer stopped, Kafka lag grows, after restart it catches up and loses nothing. |

## Load tests

k6 runs in Docker, nothing to install.

```powershell
make race MODE=naive    # till race with lost updates
make race MODE=atomic   # same race, no overselling
make flash              # 1000 buyers, 50 items, through the whole saga
```

## Services

| Service | Job | Storage | Host port |
|---|---|---|---|
| **order-service** | takes orders from all channels, runs the saga, idempotency | PostgreSQL primary `:5441` + replica `:5446` | 8081 |
| **inventory-service ×2** | products and stock, reservations, gRPC, expiring holds (leader only) | PostgreSQL, 2 shards `:5443`, `:5444` | 8082, 8083 (gRPC 9191, 9192) |
| **payment-service** | fake card provider, double-entry ledger, refunds | PostgreSQL `:5445` | 8084 |
| **catalog-service** | CQRS read model: search, filters, facets | MongoDB replica set ×3 `:27021-27023` | 8085 |
| **channel-sync-service** | pushes stock to marketplaces, receives Kaspi webhooks | stateless | 8086 |
| **marketplace-mock** | stand-in for Kaspi and the site: offers API, outages, duplicate webhooks | in memory | 8087 |
| **console** | web console: live Kafka stream (SSE), OpenAPI, cluster state | none | 8090 |
| Kafka ×3 (KRaft) | event bus | log | 29092-29094 |
| etcd ×3 | consensus: leader election, fencing | Raft log | 2379 |
| Kafka UI (optional, `--profile tools`) | topics, partitions, consumer lag | none | 8080 |

Each service is a standalone Go module with its own `go.mod`, `Dockerfile`, `.dockerignore` and `.gitignore`. No code is shared between services; each keeps its own copy in `internal/`. Contracts live in `contracts/`, and `make proto` writes the generated code into each service. Settings are in `services/<name>/.env.example`; to change them, put the same keys into `.env` next to it.

## Course topics in the code

| Topic (points) | How it is done | Where to look |
|---|---|---|
| **Architecture** (10) | database per service; sync REST and gRPC, async Kafka; reliability, scalability, maintainability | `docker-compose.yml`, `services/*/main.go` |
| **Data models, query, storage** (15) | relational model with JSONB attributes; documents in MongoDB; B-tree, GIN, partial, text and wildcard indexes; keyset pagination, `GROUP BY ROLLUP`, `$facet`; `EXPLAIN ANALYZE` over the API | `services/*/internal/**/schema.sql`, `services/catalog-service/internal/catalog/catalog.go` |
| **Encoding** (5) | Protobuf for events and gRPC, JSON on REST; envelope with `oneof`; schema evolution; `buf breaking` | `contracts/proto/`, `contracts/encbench`, `contracts/encbench/compat_test.go` |
| **Replication and partitioning** (10) | PG streaming replication (async and sync), MongoDB replica set, Kafka RF 3; hash sharding with 16 buckets; monthly RANGE partitions; Kafka partitions by key | `deploy/postgres/*`, `services/inventory-service/internal/shard/router.go` |
| **Transactions and consistency** (15) | ACID with outbox; atomic conditional UPDATE; `FOR UPDATE`; SERIALIZABLE against write skew; saga instead of 2PC; Idempotency-Key, inbox; read-your-writes by LSN | `services/inventory-service/internal/store/store.go`, `services/payment-service/internal/ledger/ledger.go`, `services/order-service/internal/saga/saga.go` |
| **Distributed systems** (10) | timeouts, retry with backoff and jitter, circuit breaker, dead letters, graceful shutdown, health checks, zombie leader and fencing, versions instead of clocks | `services/channel-sync-service/internal/retry`, `services/channel-sync-service/internal/breaker`, `services/channel-sync-service`, `scripts/chaos/*` |
| **Consistency and consensus** | etcd (Raft) leader election with fencing; Kafka KRaft; MongoDB elections; strong stock vs eventual catalog | `services/inventory-service/internal/election/election.go`, `runExpirer` in `services/inventory-service/main.go` |
| **Event-driven architecture** (15) | orchestrated saga on 4 topics, at-least-once with idempotent consumers, order by key, compacted topics, dead letters, consumer groups | `services/order-service/internal/kafkax`, `services/order-service/internal/outbox`, `services/order-service/internal/inbox`, `services/*/internal/messaging` |

## Measured results

Local run on Docker Desktop.

| Experiment | Result |
|---|---|
| Till: 300 parallel sales, stock 50, `naive` read-modify-write | **300** sold (250 oversold, about 285 lost updates) |
| Same with `atomic`, `for_update`, `serializable` | exactly **50** sold |
| Ledger: 20 parallel withdrawals of 100 from 1000 | READ COMMITTED: balance **-900** (write skew); SERIALIZABLE: balance 0 |
| Flash sale: 1000 orders through the saga, stock 50 | about 950 accepted, **exactly 50 CONFIRMED**, `available = 0` |
| Saga end to end | about 0.3 s |
| Inventory leader dies (lease TTL 5 s) | new leader in about 3 s |
| MongoDB primary killed | new primary in about 10 s |
| OrderCreated: JSON vs Protobuf | 379 B vs 185 B, about 2× faster |

## Repository layout

```
contracts/              .proto files, buf config, baseline for buf breaking
  encbench/             JSON vs Protobuf, schema evolution
services/               each service is a standalone project
  order-service/        internal/{saga,service,store,api,messaging,invclient}
  inventory-service/    internal/{shard,store,service,api,messaging}
  payment-service/      internal/{ledger,api}
  catalog-service/      internal/catalog
  channel-sync-service/ internal/sync
  marketplace-mock/
  console/              internal/live (Kafka tail, SSE), web/static (HTML, JS, i18n, openapi.json)
deploy/                 postgres replication, mongo rs.initiate, kafka topics
scripts/                run.cmd, run.sh, demo.ps1, seed.ps1, chaos/*.ps1, products/
  loadtest/             k6: pos-race.js, flash-sale.js
docs/                   architecture, contracts, defense notes
```

Database schemas: `schema.sql` in order, inventory and payment services; shared tables in `services/order-service/internal/outbox/outbox.go` and `services/order-service/internal/inbox/inbox.go`; MongoDB indexes in `ensureIndexes` of `services/catalog-service/internal/catalog/catalog.go`.

## Design decisions

| Decision | Why | Price |
|---|---|---|
| Database per service | services deploy, scale and fail on their own | no cross-service JOIN or transaction, so a saga is needed |
| Inventory is the only source of truth for stock | the gRPC check in order is only a fast filter; one atomic `UPDATE ... WHERE available >= qty` decides | at a flash sale the API accepts more orders than get confirmed |
| Transactional outbox | the change and its event are saved in one transaction; Kafka down means events wait; the relay wakes on `NOTIFY` at commit | a relay process and an extra table |
| At-least-once plus idempotency | duplicates are absorbed by `inbox`, primary keys, versions and Idempotency-Key | every consumer has to be written with care |
| Orchestrated saga, not 2PC | no locks held across services, no blocked coordinator | intermediate states are visible; compensations are needed |
| Hash sharding with virtual buckets | even spread; a new shard takes whole buckets | queries not by SKU go to every shard |
| etcd leader with fencing | exactly one instance expires holds; the database rejects a zombie leader | one more cluster to run |
| CQRS catalog in MongoDB | writes stay normalized and sharded; reads get text search and facets | reads are eventually consistent |

## Other documents

| Document | English | Русский | Қазақша |
|---|---|---|---|
| How it works, every endpoint | | [HOW_IT_WORKS.ru.md](docs/HOW_IT_WORKS.ru.md) | |
| Event and API contracts | [CONTRACTS.md](docs/CONTRACTS.md) | [CONTRACTS.ru.md](docs/CONTRACTS.ru.md) | [CONTRACTS.kk.md](docs/CONTRACTS.kk.md) |
| Defense notes | [DEFENSE.md](docs/DEFENSE.md) | [DEFENSE.ru.md](docs/DEFENSE.ru.md) | [DEFENSE.kk.md](docs/DEFENSE.kk.md) |
| Architecture diagram | [architecture.svg](docs/architecture.svg) | | |
