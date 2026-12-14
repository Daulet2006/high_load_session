// Package kafkax wraps segmentio/kafka-go: a producer configured for
// durability and a consumer-group runner with at-least-once semantics.
package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"

	"omnistock/pkg/retry"
)

// Header names put on every message.
const (
	HeaderEventType   = "event-type"
	HeaderContentType = "content-type"
	ContentProtobuf   = "application/x-protobuf"
)

// NewWriter creates the producer.
//   - RequiredAcks=all: the leader answers only after every in-sync replica has
//     the record. Together with min.insync.replicas=2 on the topic, an
//     acknowledged message survives the loss of any single broker.
//   - Murmur2 balancer: hash(key) % partitions, the same function as the Java
//     client, so all events of one key go to one partition (ordering per key).
func NewWriter(brokers []string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     kafka.Murmur2Balancer{},
		RequiredAcks: kafka.RequireAll,
		BatchTimeout: 5 * time.Millisecond,
		MaxAttempts:  10,
		WriteTimeout: 10 * time.Second,
	}
}

// Header returns the value of a header or "".
func Header(m kafka.Message, key string) string {
	for _, h := range m.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// ErrPoison marks a message that can never be processed (e.g. it cannot be
// decoded). It is logged and skipped instead of blocking the partition forever.
var ErrPoison = errors.New("poison message")

// Poison wraps err as a poison-message error.
func Poison(err error) error { return fmt.Errorf("%w: %v", ErrPoison, err) }

// Handler processes one message. Returning nil commits the offset.
type Handler func(ctx context.Context, m kafka.Message) error

// ConsumerConfig configures RunGroup.
type ConsumerConfig struct {
	Brokers []string
	GroupID string
	Topics  []string
	// Workers is the number of readers in this process. Readers of one group
	// split the partitions between them (and with other instances), so the
	// partitions are processed in parallel and each partition stays ordered.
	Workers int
}

// RunGroup starts cfg.Workers readers and blocks until ctx is cancelled.
//
// Delivery semantics: at-least-once. The offset is committed only after the
// handler returned nil (its DB transaction committed). A crash between the
// commit of the transaction and the commit of the offset re-delivers the
// message, so every handler must be idempotent (inbox table / versions).
func RunGroup(ctx context.Context, cfg ConsumerConfig, h Handler) error {
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	g, gctx := errgroup.WithContext(ctx)
	for i := 1; i <= cfg.Workers; i++ {
		g.Go(func() error { return runReader(gctx, cfg, i, h) })
	}
	return g.Wait()
}

func runReader(ctx context.Context, cfg ConsumerConfig, worker int, h Handler) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     cfg.GroupID,
		GroupTopics: cfg.Topics,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
		// MaxWait is how long the broker holds an empty fetch. A new message
		// ends the wait at once, so a long value adds no latency and only
		// cuts idle fetch requests.
		MaxWait:           2 * time.Second,
		SessionTimeout:    6 * time.Second,
		RebalanceTimeout:  5 * time.Second,
		HeartbeatInterval: time.Second,
		ReadBackoffMin:    50 * time.Millisecond,
		ReadBackoffMax:    500 * time.Millisecond,
	})
	defer r.Close()
	log := slog.With("group", cfg.GroupID, "worker", worker)
	backoff := retry.Policy{Attempts: 1 << 30, Base: 200 * time.Millisecond, Max: 5 * time.Second}

	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Error("fetch failed", "err", err)
			retry.Sleep(ctx, time.Second)
			continue
		}
		mlog := log.With("topic", m.Topic, "partition", m.Partition, "offset", m.Offset,
			"key", string(m.Key), "type", Header(m, HeaderEventType))
		mlog.Info("[CONSUMED]")

		// Retry until the handler succeeds: an unprocessed message is never committed.
		err = retry.Do(ctx, backoff, func(attempt int) error {
			err := h(ctx, m)
			if err != nil && errors.Is(err, ErrPoison) {
				return retry.Permanent(err)
			}
			if err != nil {
				mlog.Warn("handler failed, will retry", "attempt", attempt, "err", err)
			}
			return err
		})
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			mlog.Error("skipping poison message", "err", err)
		}
		if err := r.CommitMessages(ctx, m); err != nil && ctx.Err() == nil {
			mlog.Error("commit failed", "err", err)
		}
	}
}
