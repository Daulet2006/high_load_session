-- Orders live on the primary; the replica gets them via WAL streaming.

-- One row per order; version rises on every update.
CREATE TABLE IF NOT EXISTS orders (
    id            UUID PRIMARY KEY,
    channel       TEXT        NOT NULL CHECK (channel IN ('KASPI', 'SITE', 'POS')),
    customer      TEXT        NOT NULL,
    status        TEXT        NOT NULL CHECK (status IN ('PENDING', 'STOCK_RESERVED', 'CONFIRMED', 'CANCELLED')),
    total_kzt     BIGINT      NOT NULL CHECK (total_kzt >= 0),
    cancel_reason TEXT,
    refund_status TEXT CHECK (refund_status IN ('REQUESTED', 'REFUNDED')),
    payment_id    TEXT,
    version       INT         NOT NULL DEFAULT 1,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Equality column first, then sort: list queries read n index rows and stop.
CREATE INDEX IF NOT EXISTS orders_status_created_idx   ON orders (status, created_at DESC, id);
CREATE INDEX IF NOT EXISTS orders_customer_created_idx ON orders (customer, created_at DESC, id);
CREATE INDEX IF NOT EXISTS orders_created_idx          ON orders (created_at DESC, id);

-- Order lines; price is copied at order time.
CREATE TABLE IF NOT EXISTS order_items (
    order_id  UUID   NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    sku       TEXT   NOT NULL,
    qty       INT    NOT NULL CHECK (qty > 0),
    price_kzt BIGINT NOT NULL CHECK (price_kzt > 0),
    PRIMARY KEY (order_id, sku)
);

-- Status timeline of every order, for debugging the saga.
CREATE TABLE IF NOT EXISTS order_history (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id    UUID        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    from_status TEXT,
    to_status   TEXT        NOT NULL,
    cause       TEXT        NOT NULL,
    at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS order_history_order_idx ON order_history (order_id, id);

-- Idempotency-Key -> order; a retried POST returns the original order.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    key          TEXT PRIMARY KEY,
    request_hash TEXT        NOT NULL,
    order_id     UUID        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
