// Package sync pushes stock levels to external sales channels (Kaspi, the
// web shop...) and ingests orders from them.
//
// External systems fail in every possible way: slow answers, 5xx, outages.
// The pipeline per channel is:
//
//	timeout (2s) -> retry with backoff+jitter (3 attempts) -> circuit breaker
//	-> on final failure: dead-letter queue (stock.sync.dlq), replayable later
//
// The partition is never blocked by one bad channel, and nothing is lost.
package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/breaker"
	"omnistock/pkg/events"
	"omnistock/pkg/kafkax"
	"omnistock/pkg/retry"
)

const producer = "channel-sync-service"

// Syncer owns one breaker per channel.
type Syncer struct {
	marketplace string
	channels    []string
	breakers    map[string]*breaker.Breaker
	http        *http.Client
	writer      *kafka.Writer
	brokers     []string
	policy      retry.Policy
}

// New creates the syncer.
func New(marketplaceURL string, channels []string, writer *kafka.Writer, brokers []string) *Syncer {
	s := &Syncer{marketplace: marketplaceURL, channels: channels, breakers: map[string]*breaker.Breaker{},
		http: &http.Client{Timeout: 2 * time.Second}, writer: writer, brokers: brokers,
		policy: retry.Policy{Attempts: 3, Base: 200 * time.Millisecond, Max: 2 * time.Second}}
	for _, ch := range channels {
		s.breakers[ch] = breaker.New(ch, 5, 10*time.Second, func(name string, from, to breaker.State) {
			slog.Warn("[BREAKER] state change", "channel", name, "from", from, "to", to)
		})
	}
	return s
}

// Breakers reports the state of every breaker.
func (s *Syncer) Breakers() map[string]breaker.State {
	out := map[string]breaker.State{}
	for ch, b := range s.breakers {
		out[ch] = b.State()
	}
	return out
}

// HandleStockChanged is the Kafka handler for stock.changes.
func (s *Syncer) HandleStockChanged(ctx context.Context, m kafka.Message) error {
	var ev eventsv1.StockChanged
	if err := proto.Unmarshal(m.Value, &ev); err != nil {
		return kafkax.Poison(err)
	}
	for _, ch := range s.channels {
		if err := s.pushWithProtection(ctx, ch, &ev); err != nil {
			slog.Warn("push failed, sending to DLQ", "channel", ch, "sku", ev.Sku, "version", ev.Version, "err", err)
			if err := s.deadLetter(ctx, m, ch, err, s.policy.Attempts); err != nil {
				return err // DLQ unavailable: do not commit, Kafka will re-deliver
			}
		}
	}
	return nil
}

func (s *Syncer) pushWithProtection(ctx context.Context, channel string, ev *eventsv1.StockChanged) error {
	return s.breakers[channel].Do(func() error {
		return retry.Do(ctx, s.policy, func(attempt int) error {
			err := s.push(ctx, channel, ev)
			if err != nil {
				slog.Info("push attempt failed", "channel", channel, "sku", ev.Sku, "attempt", attempt, "err", err)
			}
			return err
		})
	})
}

// push sends the new stock level. The marketplace keeps the highest version,
// so re-sending (retry, DLQ replay, duplicate event) is harmless: idempotent.
func (s *Syncer) push(ctx context.Context, channel string, ev *eventsv1.StockChanged) error {
	body, _ := json.Marshal(map[string]any{"available": ev.Available, "version": ev.Version})
	url := fmt.Sprintf("%s/channels/%s/offers/%s", s.marketplace, channel, ev.Sku)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return retry.Permanent(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	switch {
	case resp.StatusCode < 300:
		return nil
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return fmt.Errorf("channel %s answered %d", channel, resp.StatusCode)
	default:
		return retry.Permanent(fmt.Errorf("channel %s rejected update: %d", channel, resp.StatusCode))
	}
}

func (s *Syncer) deadLetter(ctx context.Context, m kafka.Message, channel string, cause error, attempts int) error {
	dl := &eventsv1.DeadLetter{Meta: events.NewMeta(producer), OriginalTopic: m.Topic,
		OriginalKey: string(m.Key), OriginalValue: m.Value, Channel: channel, Error: cause.Error(), Attempts: int32(attempts)}
	b, err := proto.Marshal(dl)
	if err != nil {
		return err
	}
	return s.writer.WriteMessages(ctx, kafka.Message{Topic: events.TopicStockSyncDLQ, Key: m.Key, Value: b,
		Headers: []kafka.Header{{Key: kafkax.HeaderEventType, Value: []byte("DeadLetter")}}})
}

// ReplayResult summarises a DLQ replay.
type ReplayResult struct {
	Read       int `json:"read"`
	Delivered  int `json:"delivered"`
	DeadAgain  int `json:"deadAgain"`
	Unreadable int `json:"unreadable"`
}

// ReplayDLQ reads the dead-letter topic with its own consumer group until it
// is drained (no message for 3s) and tries every update again.
func (s *Syncer) ReplayDLQ(ctx context.Context) (ReplayResult, error) {
	var res ReplayResult
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: s.brokers, GroupID: "channel-sync-dlq-replayer",
		Topic: events.TopicStockSyncDLQ, StartOffset: kafka.FirstOffset, MaxWait: 500 * time.Millisecond})
	defer r.Close()
	for {
		fctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		m, err := r.FetchMessage(fctx)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return res, nil // drained
			}
			return res, err
		}
		res.Read++
		var dl eventsv1.DeadLetter
		var ev eventsv1.StockChanged
		if proto.Unmarshal(m.Value, &dl) != nil || proto.Unmarshal(dl.OriginalValue, &ev) != nil {
			res.Unreadable++
		} else if err := s.pushWithProtection(ctx, dl.Channel, &ev); err != nil {
			orig := kafka.Message{Topic: dl.OriginalTopic, Key: []byte(dl.OriginalKey), Value: dl.OriginalValue}
			if err := s.deadLetter(ctx, orig, dl.Channel, err, int(dl.Attempts)+s.policy.Attempts); err != nil {
				return res, err
			}
			res.DeadAgain++
		} else {
			res.Delivered++
			slog.Info("DLQ message delivered", "channel", dl.Channel, "sku", ev.Sku, "version", ev.Version)
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			return res, err
		}
	}
}
