-- payment-service: double-entry ledger.
-- Money is never stored as a mutable "balance" column. Every movement is a
-- ledger transaction made of entries whose amounts sum to zero (what leaves
-- one account enters another). A balance is SUM(amount) of an account.

CREATE TABLE IF NOT EXISTS accounts (
    id         TEXT PRIMARY KEY,
    kind       TEXT        NOT NULL CHECK (kind IN ('CUSTOMER', 'MERCHANT', 'BANK')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO accounts (id, kind) VALUES ('merchant', 'MERCHANT'), ('bank', 'BANK') ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS ledger_entries (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tx_id      UUID        NOT NULL,
    account_id TEXT        NOT NULL REFERENCES accounts (id),
    amount_kzt BIGINT      NOT NULL CHECK (amount_kzt <> 0),
    kind       TEXT        NOT NULL,      -- TOPUP / PAYMENT / REFUND / DEMO
    order_id   UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ledger_account_idx ON ledger_entries (account_id);
CREATE INDEX IF NOT EXISTS ledger_tx_idx      ON ledger_entries (tx_id);

-- Invariant enforced by the database itself: every ledger transaction is
-- balanced. A DEFERRED constraint trigger checks it at COMMIT time, after all
-- entries of the transaction are inserted.
CREATE OR REPLACE FUNCTION ledger_check_balanced() RETURNS trigger AS $$
BEGIN
    IF (SELECT SUM(amount_kzt) FROM ledger_entries WHERE tx_id = NEW.tx_id) <> 0 THEN
        RAISE EXCEPTION 'unbalanced ledger transaction %', NEW.tx_id;
    END IF;
    RETURN NULL;
END $$ LANGUAGE plpgsql;

DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'ledger_balanced') THEN
        CREATE CONSTRAINT TRIGGER ledger_balanced AFTER INSERT ON ledger_entries
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_check_balanced();
    END IF;
END $$;

-- One payment per order (PK = order_id): a duplicate PaymentRequested cannot
-- charge the customer twice.
CREATE TABLE IF NOT EXISTS payments (
    order_id   UUID PRIMARY KEY,
    payment_id UUID        NOT NULL UNIQUE,
    customer   TEXT        NOT NULL,
    amount_kzt BIGINT      NOT NULL,
    status     TEXT        NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED', 'REFUNDED')),
    reason     TEXT,
    attempts   INT         NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
