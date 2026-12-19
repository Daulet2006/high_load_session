// Package outbox saves events in the same DB transaction as the data,
// then a relay sends them to Kafka. No event is lost, duplicates are possible.
package outbox

// KAFKA: sends saved events
// DB: table outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	"omnistock/inventory-service/internal/kafkax"
)

const Schema = `
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    message_key  TEXT        NOT NULL,
    event_type   TEXT        NOT NULL,
    payload      BYTEA       NOT NULL,   -- protobuf
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
-- small index: only unpublished rows
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
`

// Enqueue adds an event inside the business transaction.
func Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, msg proto.Message) error {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode %T: %w", msg, err)
	}
	// pg_notify fires only at COMMIT and wakes the relay.
	_, err = tx.Exec(ctx, `
		WITH ins AS (
			INSERT INTO outbox (topic, message_key, event_type, payload) VALUES ($1, $2, $3, $4) RETURNING id
		)
		SELECT pg_notify('`+notifyChannel+`', '') FROM ins`,
		topic, key, eventType(msg), payload)
	return err
}

const notifyChannel = "outbox_new"

// eventType returns a name like "OrderEvent.created".
func eventType(msg proto.Message) string {
	name := string(msg.ProtoReflect().Descriptor().Name())
	md := msg.ProtoReflect()
	if oneof := md.Descriptor().Oneofs().ByName("payload"); oneof != nil {
		if f := md.WhichOneof(oneof); f != nil {
			return name + "." + string(f.Name())
		}
	}
	return name
}

// Relay moves outbox rows from one database to Kafka.
type Relay struct {
	name   string
	pool   *pgxpool.Pool
	writer *kafka.Writer
}

func NewRelay(name string, pool *pgxpool.Pool, writer *kafka.Writer) *Relay {
	return &Relay{name: name, pool: pool, writer: writer}
}

const (
	idleInterval = time.Second // fallback poll
	batchSize    = 200
)

// Run wakes on NOTIFY and also polls every second.
// If Kafka is down, rows stay in the table and are sent later.
func (r *Relay) Run(ctx context.Context) error {
	wake := make(chan struct{}, 1)
	go r.listen(ctx, wake)
	tick := time.NewTicker(idleInterval)
	defer tick.Stop()
	cleanup := time.NewTicker(time.Minute)
	defer cleanup.Stop()
	for {
		for {
			n, err := r.publishBatch(ctx)
			if err != nil {
				if ctx.Err() == nil {
					slog.Error("outbox relay failed", "relay", r.name, "err", err)
				}
				break
			}
			if n < batchSize {
				break
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-cleanup.C:
			_, _ = r.pool.Exec(ctx, `DELETE FROM outbox WHERE published_at < now() - interval '1 hour'`)
		case <-wake:
		case <-tick.C:
		}
	}
}

// listen waits for NOTIFY on its own connection and reconnects on errors.
func (r *Relay) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		conn, err := r.pool.Acquire(ctx)
		if err == nil {
			_, err = conn.Exec(ctx, "LISTEN "+notifyChannel)
			for err == nil {
				if _, err = conn.Conn().WaitForNotification(ctx); err == nil {
					select {
					case wake <- struct{}{}:
					default:
					}
				}
			}
			_ = conn.Conn().Close(context.Background()) // do not reuse a listening connection
			conn.Release()
		}
		if ctx.Err() == nil {
			slog.Warn("outbox listener reconnecting", "relay", r.name, "err", err)
			time.Sleep(idleInterval)
		}
	}
}

// publishBatch sends rows in id order and marks them published.
// SKIP LOCKED: two relays never take the same row.
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	n := 0
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, topic, message_key, event_type, payload FROM outbox
			WHERE published_at IS NULL ORDER BY id LIMIT $1
			FOR UPDATE SKIP LOCKED`, batchSize)
		if err != nil {
			return err
		}
		var ids []int64
		var msgs []kafka.Message
		for rows.Next() {
			var id int64
			var topic, key, typ string
			var payload []byte
			if err := rows.Scan(&id, &topic, &key, &typ, &payload); err != nil {
				return err
			}
			ids = append(ids, id)
			msgs = append(msgs, kafka.Message{
				Topic: topic, Key: []byte(key), Value: payload,
				Headers: []kafka.Header{
					{Key: kafkax.HeaderEventType, Value: []byte(typ)},
					{Key: kafkax.HeaderContentType, Value: []byte(kafkax.ContentProtobuf)},
				},
			})
		}
		if err := rows.Err(); err != nil || len(msgs) == 0 {
			return err
		}
		wctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if err := r.writer.WriteMessages(wctx, msgs...); err != nil {
			return fmt.Errorf("write to kafka: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return err
		}
		for _, m := range msgs {
			slog.Info("[PRODUCED]", "relay", r.name, "topic", m.Topic, "key", string(m.Key),
				"type", kafkax.Header(m, kafkax.HeaderEventType), "bytes", len(m.Value))
		}
		n = len(msgs)
		return nil
	})
	return n, err
}
