-- inventory-service schema. The same schema is applied to EVERY shard; a row
-- lives on exactly one shard, chosen by hash(sku) (see internal/shard).

-- Product master data. Attributes differ per category (size for shoes,
-- memory for phones...), so they are stored as JSONB: a document inside a
-- relational row. The GIN index makes `attributes @> '{"color":"black"}'` fast.
CREATE TABLE IF NOT EXISTS products (
    sku        TEXT PRIMARY KEY,
    name       TEXT        NOT NULL,
    category   TEXT        NOT NULL,
    price_kzt  BIGINT      NOT NULL CHECK (price_kzt > 0),
    attributes JSONB       NOT NULL DEFAULT '{}',
    version    BIGINT      NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS products_category_idx   ON products (category);
CREATE INDEX IF NOT EXISTS products_attributes_gin ON products USING GIN (attributes jsonb_path_ops);

-- Current stock level per sku. Invariant: received = available + reserved + sold.
-- CHECK constraints are the last line of defence: even buggy code cannot
-- commit a negative stock.
CREATE TABLE IF NOT EXISTS stock (
    sku        TEXT PRIMARY KEY REFERENCES products (sku),
    warehouse  TEXT        NOT NULL DEFAULT 'ALA-1',
    received   INT         NOT NULL DEFAULT 0 CHECK (received  >= 0),
    available  INT         NOT NULL DEFAULT 0 CHECK (available >= 0),
    reserved   INT         NOT NULL DEFAULT 0 CHECK (reserved  >= 0),
    sold       INT         NOT NULL DEFAULT 0 CHECK (sold      >= 0),
    version    BIGINT      NOT NULL DEFAULT 1,   -- bumped on every change, sent in stock.changed
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Holds placed by orders. PK (order_id, sku) makes reservation idempotent:
-- a re-delivered OrderCreated finds the row and does not reserve twice.
CREATE TABLE IF NOT EXISTS reservations (
    order_id   UUID        NOT NULL,
    sku        TEXT        NOT NULL REFERENCES products (sku),
    qty        INT         NOT NULL CHECK (qty > 0),
    status     TEXT        NOT NULL CHECK (status IN ('ACTIVE','COMMITTED','RELEASED','EXPIRED','REJECTED')),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, sku)
);
-- Partial index: the expirer only scans ACTIVE holds ordered by expiry. Old
-- COMMITTED/RELEASED rows (the vast majority) are not in the index at all.
CREATE INDEX IF NOT EXISTS reservations_active_expiry_idx
    ON reservations (expires_at) WHERE status = 'ACTIVE';

-- Append-only audit log of every stock change, partitioned by month
-- (declarative RANGE partitioning). Queries with a time filter only touch the
-- relevant partitions (partition pruning), and old months can be dropped or
-- archived instantly with DROP/DETACH PARTITION instead of a huge DELETE.
CREATE TABLE IF NOT EXISTS stock_movements (
    id              BIGINT GENERATED ALWAYS AS IDENTITY,
    sku             TEXT        NOT NULL,
    delta_available INT         NOT NULL,
    delta_reserved  INT         NOT NULL,
    delta_sold      INT         NOT NULL,
    reason          TEXT        NOT NULL,
    order_id        UUID,
    fencing_token   BIGINT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
CREATE TABLE IF NOT EXISTS stock_movements_default PARTITION OF stock_movements DEFAULT;
CREATE INDEX IF NOT EXISTS stock_movements_sku_idx ON stock_movements (sku, created_at DESC);

-- POS (offline till) sales, one row per sale. Used by the isolation-level
-- demo: the number of rows is the real number of items sold.
CREATE TABLE IF NOT EXISTS pos_sales (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku        TEXT        NOT NULL,
    qty        INT         NOT NULL,
    mode       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pos_sales_sku_idx ON pos_sales (sku);

-- Fencing: highest leader token that has written to this shard. A write with
-- a smaller token comes from a deposed leader and is refused.
CREATE TABLE IF NOT EXISTS leader_fence (
    resource   TEXT PRIMARY KEY,
    token      BIGINT      NOT NULL,
    holder     TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO leader_fence (resource, token) VALUES ('reservation-expirer', 0) ON CONFLICT DO NOTHING;
