// Package inbox skips Kafka events that were already processed.
package inbox

// DB: table inbox

import (
	"context"

	"github.com/jackc/pgx/v5"
)

const Schema = `
CREATE TABLE IF NOT EXISTS inbox (
    event_id     UUID        PRIMARY KEY,
    topic        TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
`

// FirstTime returns false for a duplicate event.
// Call it in the same transaction as the data change.
func FirstTime(ctx context.Context, tx pgx.Tx, eventID, topic string) (bool, error) {
	tag, err := tx.Exec(ctx,
		`INSERT INTO inbox (event_id, topic) VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING`,
		eventID, topic)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}
