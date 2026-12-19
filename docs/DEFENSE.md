# Defense notes

**English** | [Русский](DEFENSE.ru.md) | [Қазақша](DEFENSE.kk.md)

## Contents

1. [Before the defense](#1-before-the-defense)
2. [Demo plan, about 12 minutes](#2-demo-plan-about-12-minutes)
3. [Questions and answers](#3-questions-and-answers)
4. [Changing code live](#4-changing-code-live)
5. [Known limits](#5-known-limits)

## 1. Before the defense

Run 15 minutes before:

```powershell
docker compose down -v; docker compose up -d --build   # clean start
docker compose ps                                       # everything healthy
pwsh ./scripts/seed.ps1
```

Open:

| Tab | Address |
|---|---|
| Web console (main screen) | http://localhost:8090 |
| Kafka UI, optional (consumer groups, lag) | `docker compose --profile tools up -d kafka-ui`, then http://localhost:8080 |
| Diagram | `docs/architecture.png` |
| Logs | `docker compose logs -f order-service inventory-1 inventory-2 payment-service` |

The project is solo, so you answer for all of the code. Walk through every step below once before the defense.

## 2. Demo plan, about 12 minutes

| # | What to show | Where |
|---|---|---|
| 1 | Business problem, diagram: database per service, sync vs async | `docs/architecture.png`, console Live flow |
| 2 | Saga happy path: 7 events move across the diagram; the step by step view shows the customer waits only for the first answer | Live flow, **Place order** |
| 3 | Idempotency: Kaspi sends one webhook 5 times, 1 order is created | Live flow, **Kaspi order sent 5 times** |
| 4 | Compensation: card declined, hold released | Live flow, **Order with a declined card** |
| 5 | No overselling: 30 buyers, confirmed never exceeds stock | Live flow, **Flash sale** |
| 6 | Isolation: naive sells 300 of 50, atomic and serializable exactly 50 | `demo.ps1` step 5 or API `POST /pos/sales` |
| 7 | Write skew in the ledger, SERIALIZABLE | API `POST /admin/write-skew-demo` |
| 8 | Replication and read-your-writes | API `GET /orders/{id}` with `consistency`, `chaos/replica-lag.ps1` |
| 9 | Shards, partitions, EXPLAIN | Cluster (shard map), API `GET /admin/explain/{name}` |
| 10 | Protobuf and schema evolution | `cd contracts && go run ./encbench` |
| 11 | Failures: Kafka broker, leader with fencing, Kaspi outage | `docker stop kafka-2` and Cluster; Cluster **Freeze the leader**; Live flow **Take Kaspi down** |

The scripts `demo.ps1` and `chaos/*.ps1` are the backup plan if the browser fails.

## 3. Questions and answers

### Architecture (10)

| Question | Answer | Code |
|---|---|---|
| Why so many services? | Split by business capability and load profile. Orders: many writes, history, idempotency. Stock: hot rows, so sharding. Payments: money, strict isolation. Catalog: reads and search. Integrations: unreliable outside APIs. Each has its own database, so each deploys, scales and fails alone. | `docker-compose.yml` |
| Does the customer wait for the whole saga? | No. The customer waits only for `201 PENDING` (tens of ms). Holding stock and payment run afterwards through Kafka; the page asks `GET /orders/{id}` again and shows CONFIRMED or CANCELLED. The customer is needed only to start the order. | Live flow, Step by step |
| When sync, when async? | Sync only for what the user waits for: REST from the client, gRPC `GetProducts` for prices. Everything that can wait and must survive a crash goes async: hold, payment, projections. With payment-service down, orders are still accepted. | `chaos/late-payment.ps1` |
| Reliability, scalability, maintainability? | Reliability: outbox, at-least-once with idempotency, retries, breaker, dead letters, replication, CHECK constraints, `audit` endpoints. Scalability: inventory shards, 6 partitions per topic, read replica, CQRS. Maintainability: one language, layers `api/service/store/messaging`, saga as a pure function with tests, contracts in `.proto`. | |

### Data models, query, storage (15)

| Question | Answer | Code |
|---|---|---|
| Why PostgreSQL and MongoDB? | Orders, stock and money are relational data with invariants and transactions. The catalog is one document per product with different attributes per category, text search and facets. On the write side attributes live in JSONB: a document inside a row. | `schema.sql`, `catalog.go` |
| Which indexes and why? | `orders(status, created_at DESC, id)`: composite B-tree, reads n rows without sorting. `reservations(expires_at) WHERE status='ACTIVE'`: partial, only active holds. `products USING GIN (attributes jsonb_path_ops)` for `@>`. `outbox(id) WHERE published_at IS NULL`: tiny, only unsent rows. MongoDB: text, compound `(category, priceKzt)`, wildcard `attributes.$**`. | `GET /admin/explain/expiry?noseqscan=1` |
| Why a seq scan in EXPLAIN? | The table fits in one page, so seq scan is cheaper. `noseqscan=1` shows the index the planner would take on big data. | |
| B-tree vs LSM? | PostgreSQL and WiredTiger use B-trees: update in place, fast reads, page write amplification. LSM (Cassandra, RocksDB) writes to a memtable and SSTables and compacts later: faster writes, slower reads. Kafka is an append-only log; a compacted topic behaves like "last value per key". | |
| Why keyset pagination? | `OFFSET 100000` reads and throws away 100 000 rows. `WHERE (created_at, id) < cursor` jumps through the index, page 1000 costs as much as page 1. | `GET /orders` |
| Partitioned table? | `stock_movements` is `PARTITION BY RANGE (created_at)`, one partition per month plus DEFAULT. Time filters touch one partition (pruning). An old month goes away with `DROP PARTITION` instantly. | `GET /products/{sku}/movements` |

### Encoding (5)

| Question | Answer | Code |
|---|---|---|
| Why Protobuf and not JSON? | Binary: no field names on the wire, only tags and varints. 185 bytes vs 379, about 2× faster. The schema is in `.proto`, code is generated, `buf breaking` checks compatibility. REST stays JSON for people and browsers. | `cd contracts && go run ./encbench` |
| How does the schema change without downtime? | Only new fields with new tags. Old code skips unknown fields (forward), new code sees defaults in old messages (backward). Tags are never reused, types never change. A new event is a new `oneof` variant. | `contracts/encbench/compat_test.go` |
| Avro and Schema Registry? | Avro data has no tags, so the reader needs the writer schema from a registry. Protobuf carries tags, so no registry is needed; compatibility is checked by `buf breaking` at build time. | `contracts/proto/baseline.binpb` |

### Replication and partitioning (10)

| Question | Answer | Code |
|---|---|---|
| How are orders replicated? | Physical streaming replication: the replica did `pg_basebackup`, then replays the WAL stream (hot standby, read only). Slot `replica_1` keeps WAL until the replica has it. Async by default; `chaos/sync-replication.ps1` turns on `synchronous_standby_names` and a dead replica blocks COMMIT (C over A). | `deploy/postgres/*` |
| How do you live with replica lag? | Lists and stats read from the replica (eventual). Your own fresh order uses read-your-writes: the API returns `X-Write-LSN`, the read compares it with `pg_last_wal_replay_lsn()` and falls back to the primary if the replica is behind. | `chaos/replica-lag.ps1` |
| How is inventory sharded? | `fnv32a(sku) % 16` gives a bucket, the bucket map gives the shard. Hashing spreads evenly. Buckets make resharding cheap: whole buckets move, not every key. Price: queries not by SKU go to all shards (scatter/gather). | `internal/shard/router.go` |
| An order with items on two shards? | No transaction spans two shards. One transaction per shard, in shard order. If the second fails, holds on the first are released (compensation). | `service.Reserve` |
| Kafka partitions and replicas? | 6 partitions per topic, each on 3 brokers, leaders spread. Key `order_id` keeps all events of an order in one partition, in order. A consumer group splits partitions between instances. | Cluster tab |

### Transactions and consistency (15)

| Question | Answer | Code |
|---|---|---|
| How is overselling impossible? | One atomic conditional UPDATE: `UPDATE stock SET available = available - $q, reserved = reserved + $q, version = version + 1 WHERE sku = $1 AND available - $q >= 0`. The row lock queues buyers, WHERE is checked on the latest committed row, 0 rows updated means not enough stock. `CHECK (available >= 0)` is the last guard. | `store.ApplyDelta` |
| Show a lost update. | Mode `naive`: SELECT, check in Go, `UPDATE SET available = <read - 1>`. Two transactions read 5, both write 4, one sale is lost. Result: 300 sales from stock 50. | `demo.ps1` step 5 |
| Your 3 correct modes? | `atomic`: condition inside UPDATE, fastest. `for_update`: pessimistic lock, others wait. `serializable`: SSI aborts one transaction with `40001`, we retry. | `service/pos.go`, `pgxx.Serializable` |
| Write skew, why not FOR UPDATE? | Balance is `SUM(amount)` over many rows; there is no single row to lock. Two transactions read 1000, each inserts -800 into a new row, both commit: -600. Only SERIALIZABLE catches it. | `POST /admin/write-skew-demo` |
| Double-entry ledger? | Money is never a mutable field. Each operation is entries that sum to 0. A deferred constraint trigger checks it at COMMIT. | `GET /ledger/audit` |
| Why a transactional outbox? | "Write to DB, then send to Kafka" is not atomic: a crash in between splits the services forever. The event goes into `outbox` in the same transaction; the relay reads with `FOR UPDATE SKIP LOCKED` and publishes. It wakes on `pg_notify`, which PostgreSQL delivers only at COMMIT, and polls once a second as a fallback. Kafka down means events wait. | `services/order-service/internal/outbox` |
| Why a saga and not 2PC? | 2PC holds locks until the coordinator decides; a dead coordinator blocks everyone. A saga runs local transactions and compensates on failure. Price: intermediate states are visible; holds with TTL act as a semantic lock. | `saga.go` |
| Consistency per data? | Stock: strong (one row, atomic UPDATE). Order status: strong on the primary, eventual on the replica with read-your-writes on demand. Catalog and marketplaces: eventual, ordered by `stock.version`. | Cluster, stock table |
| Duplicates or wrong order? | Duplicates: inbox, primary keys, allowed status changes. Order inside one order is kept by the partition key; across topics `saga.Decide` ignores impossible transitions and projections apply only newer versions. | `saga.Decide` |

### Distributed systems (10)

| Question | Answer | Code |
|---|---|---|
| Which failures are handled? | Kafka broker, two brokers, inventory leader, frozen leader, MongoDB primary, replica lag and loss, payment-service down, Kaspi down, consumer down. Each has a script. | `scripts/chaos/*` |
| Timeouts, retries, jitter, breaker? | Every call has a timeout (gRPC 1 s per try, then the other instance). Retry with exponential backoff and full jitter, so 1000 clients do not retry in the same second. Breaker: after 5 failures calls to Kaspi fail at once, after 10 s one test call (half-open). Undelivered updates go to the dead letter topic, `POST /admin/dlq/replay` resends. | `services/channel-sync-service/internal/retry`, `services/channel-sync-service/internal/breaker` |
| Why versions and not timestamps? | Clocks drift and NTP can move them back, so "latest by time" is unsafe. The stock row has a monotonic `version` bumped by the database in the same transaction. | |
| Idempotent incoming requests? | A client retries when it gets no answer (timeout is not failure). `Idempotency-Key` and a body hash are saved with the order in one transaction. A retry returns the same order; same key with another body gives 422. | `idempotency_keys` |

### Consistency and consensus

| Question | Answer | Code |
|---|---|---|
| Why etcd if there is PostgreSQL? | The hold expirer must run on exactly one instance. That is leader election, a consensus problem. etcd runs Raft: a write counts when a majority (2 of 3) has it; without a majority it refuses to write (CP). | `services/inventory-service/internal/election` |
| How does the election work? | Each candidate creates a key with a lease (TTL 5 s). The key with the lowest revision leads and keeps the lease alive. If it dies, the lease expires and the next candidate leads. | `election.go` |
| Why a fencing token? | A leader can freeze (GC, VM pause), lose its lease and not know it. Woken up, it would write as leader. The token is the leader key revision. Every write does `UPDATE leader_fence SET token=$t WHERE token <= $t`; 0 rows means a newer leader exists, so it rolls back. The check lives in the database, not in the frozen code. | Cluster, **Freeze the leader** |
| Where else is consensus? | Kafka KRaft controllers (Raft). MongoDB primary elections, `writeConcern: majority`. Kafka ISR with `unclean.leader.election=false`. | |
| CAP and PACELC here? | Kafka with 2 brokers down refuses writes (C over A), but order-service stays up thanks to the outbox. Sync PG replication: C over A. Async: A and low latency, may lose the last commits. Catalog and marketplaces: A and L, eventual consistency. | |

### Event-driven (15)

| Question | Answer | Code |
|---|---|---|
| Orchestration or choreography? | Orchestration for the saga: order-service knows the whole flow, logic is in one tested place. Choreography for projections: inventory publishes `stock.changes` and does not know who listens. | `saga.go` |
| Commands vs events? | `payment.commands` are commands ("charge this"), one receiver. `*.events` are facts ("payment went through"), any number of subscribers. | |
| Exactly-once? | Exactly-once delivery does not exist across systems. At-least-once plus idempotent processing gives effectively-once. Kafka transactions would need a client like franz-go, and side effects in an outside DB still need idempotency. | |
| Log compaction? | `stock.changes` and `product.catalog` keep at least the last record per key. A new service can read the topic from the start and rebuild the state of every product. | |
| Scaling consumers? | 6 partitions mean up to 6 active consumers per group. Inventory runs 2 instances. Visible in Kafka UI (optional, `--profile tools`), Consumers. | |

## 4. Changing code live

| Task | Steps |
|---|---|
| Change the hold TTL | `docker-compose.yml`, `HOLD_TTL: 30s`, then `docker compose up -d inventory-1 inventory-2` |
| Add a field to an event, for example `OrderCreated.promo_code` | 1) `events.proto` in `contracts/proto`: `string promo_code = 5;` (new tag). 2) `make proto` regenerates the code in all services, then `make proto-breaking` must pass. 3) Fill it in `services/order-service/internal/service/service.go`. 4) `docker compose up -d --build order-service`. Old consumers keep working. |
| Show a breaking change being caught | Change an existing tag, for example `total_kzt = 4` to `6`. `buf breaking` exits with 100. Needs `$HOME/go/bin` in `PATH`. |
| Add a saga rule | `saga.Decide` in `services/order-service/internal/saga/saga.go`, a test in `saga_test.go`, `cd services/order-service && go test ./...` |
| Add a third shard | New `inventory-shard-2` in compose and a third URL in `SHARD_URLS`. Buckets become 0-5, 6-10, 11-15. Data does not move: buckets 6-7 and 11-15 change shard and their products become "not found". Show only on a clean stack (`down -v`, `up`, `seed.ps1`). |
| Make replication synchronous for good | `order-db-primary`: add `-c synchronous_standby_names=replica_1` |
| Change catalog read preference | `READ_PREFERENCE: primary` for catalog-service: strict reads, all load on the primary |
| Change partition count | `deploy/kafka/create-topics.sh`. You can only increase it, and the key to partition mapping changes. |

## 5. Known limits

| Limit | What production would use |
|---|---|
| Kafka producer without idempotence or transactions (kafka-go) | duplicates are absorbed by consumers today; franz-go with transactions later |
| No automatic PostgreSQL failover | Patroni with etcd; here `pg_ctl promote` by hand |
| Resharding without data migration | double writes or copy and switch the bucket map |
| No authentication or TLS | it is a lab stand |
| No metrics or tracing | Prometheus and OpenTelemetry; today JSON logs and admin endpoints |
