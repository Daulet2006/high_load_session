// Package inbox makes Kafka consumers idempotent.
//
// Kafka + outbox give at-least-once delivery, so the same event can arrive
// twice. Each consumer records the event_id of every processed event in the
// `inbox` table, in the same transaction as its state change. A duplicate hits
// the primary key and is skipped: effectively-once processing.
package inbox

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Schema is the DDL of the inbox table.
const Schema = `
CREATE TABLE IF NOT EXISTS inbox (
    event_id     UUID        PRIMARY KEY,
    topic        TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
`

// FirstTime inserts eventID and reports whether it was new. It must be called
// inside the transaction that applies the event.
func FirstTime(ctx context.Context, tx pgx.Tx, eventID, topic string) (bool, error) {
	tag, err := tx.Exec(ctx,
		`INSERT INTO inbox (event_id, topic) VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING`,
		eventID, topic)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}
