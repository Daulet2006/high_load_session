// Package kafkax holds the Kafka producer and consumer.
package kafkax

// KAFKA: connection, send and read

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"

	"omnistock/channel-sync-service/internal/retry"
)

const (
	HeaderEventType   = "event-type"
	HeaderContentType = "content-type"
	ContentProtobuf   = "application/x-protobuf"
)

// NewWriter waits for all in-sync replicas, so an acked event is not lost.
// Same key goes to the same partition, so events of one key stay in order.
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

func Header(m kafka.Message, key string) string {
	for _, h := range m.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// ErrPoison: the message can never be processed, so it is skipped.
var ErrPoison = errors.New("poison message")

func Poison(err error) error { return fmt.Errorf("%w: %v", ErrPoison, err) }

// Handler returns nil to commit the offset.
type Handler func(ctx context.Context, m kafka.Message) error

type ConsumerConfig struct {
	Brokers []string
	GroupID string
	Topics  []string
	Workers int // parallel readers; they share the partitions
}

// RunGroup reads topics at-least-once: the offset is committed after the handler.
// The same message can come twice, so handlers must be idempotent.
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
		// Long poll: fewer idle requests, no extra delay.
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

		// Retry until success; an unprocessed message is never committed.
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
