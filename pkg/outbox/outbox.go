// Package outbox implements the Transactional Outbox pattern.
//
// Problem (dual write): "UPDATE the database, then publish to Kafka" is not
// atomic. If the process crashes between the two steps, or Kafka is down, the
// database and the other services disagree forever.
//
// Solution: the event is INSERTed into the `outbox` table in the SAME local
// ACID transaction as the business change. A relay later reads unpublished
// rows and sends them to Kafka. Either both the change and the event are
// committed, or neither. The relay may send a row twice (crash after send,
// before marking it), so consumers must be idempotent: at-least-once delivery.
package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	"omnistock/pkg/kafkax"
)

// Schema is the DDL every service that publishes events includes.
const Schema = `
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT        NOT NULL,
    message_key  TEXT        NOT NULL,
    event_type   TEXT        NOT NULL,
    payload      BYTEA       NOT NULL,   -- protobuf bytes
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
-- Partial index: the relay only ever looks for unpublished rows, and this
-- index stays tiny because published rows are not in it.
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
`

// Enqueue serializes msg with protobuf and inserts it inside tx.
func Enqueue(ctx context.Context, tx pgx.Tx, topic, key string, msg proto.Message) error {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode %T: %w", msg, err)
	}
	// pg_notify inside the transaction is delivered only at COMMIT, so the
	// relay wakes exactly when the row becomes visible, on any instance.
	_, err = tx.Exec(ctx, `
		WITH ins AS (
			INSERT INTO outbox (topic, message_key, event_type, payload) VALUES ($1, $2, $3, $4) RETURNING id
		)
		SELECT pg_notify('`+notifyChannel+`', '') FROM ins`,
		topic, key, eventType(msg), payload)
	return err
}

// notifyChannel is the PostgreSQL LISTEN/NOTIFY channel that wakes relays.
const notifyChannel = "outbox_new"

// eventType names the concrete event, e.g. "OrderEvent.created".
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

// Relay publishes outbox rows of one database to Kafka.
type Relay struct {
	name   string
	pool   *pgxpool.Pool
	writer *kafka.Writer
}

// NewRelay creates a relay; name is used in logs (e.g. "shard-0").
func NewRelay(name string, pool *pgxpool.Pool, writer *kafka.Writer) *Relay {
	return &Relay{name: name, pool: pool, writer: writer}
}

const (
	idleInterval = time.Second // fallback poll; also the retry pace when Kafka is down
	batchSize    = 200
)

// Run publishes until ctx is cancelled. The relay sleeps until PostgreSQL
// notifies it (an Enqueue committed) and polls once a second as a fallback,
// so an idle service makes one cheap query per second instead of ten, and a
// committed event is still sent within milliseconds. If Kafka is unavailable
// the rows stay unpublished and are retried on the next tick: no event is lost.
func (r *Relay) Run(ctx context.Context) error {
	wake := make(chan struct{}, 1)
	go r.listen(ctx, wake)
	tick := time.NewTicker(idleInterval)
	defer tick.Stop()
	cleanup := time.NewTicker(time.Minute)
	defer cleanup.Stop()
	for {
		for { // drain while full batches are found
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

// listen holds one connection in LISTEN mode and turns notifications into
// wake-ups. On any error it reconnects; meanwhile the 1 s poll keeps working.
func (r *Relay) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		conn, err := r.pool.Acquire(ctx)
		if err == nil {
			_, err = conn.Exec(ctx, "LISTEN "+notifyChannel)
			for err == nil {
				if _, err = conn.Conn().WaitForNotification(ctx); err == nil {
					select {
					case wake <- struct{}{}:
					default: // a wake-up is already pending
					}
				}
			}
			_ = conn.Conn().Close(context.Background()) // do not return a listening conn to the pool
			conn.Release()
		}
		if ctx.Err() == nil {
			slog.Warn("outbox listener reconnecting", "relay", r.name, "err", err)
			time.Sleep(idleInterval)
		}
	}
}

// publishBatch locks up to batchSize rows with FOR UPDATE SKIP LOCKED (two
// relays never take the same row), sends them, and marks them published, all
// in one transaction. Rows are taken in id order, so per-key order is kept.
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
