// Package live feeds the web console: it tails every Kafka topic, decodes the
// protobuf payloads to JSON and streams them to browsers (Server-Sent Events).
package live

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/events"
	"omnistock/pkg/kafkax"
	"omnistock/pkg/retry"
)

// Topics lists the topics shown in the console, with the envelope of each one.
var Topics = map[string]func() proto.Message{
	events.TopicOrderEvents:     func() proto.Message { return &eventsv1.OrderEvent{} },
	events.TopicPaymentCommands: func() proto.Message { return &eventsv1.PaymentCommand{} },
	events.TopicPaymentEvents:   func() proto.Message { return &eventsv1.PaymentEvent{} },
	events.TopicInventoryEvents: func() proto.Message { return &eventsv1.InventoryEvent{} },
	events.TopicStockChanges:    func() proto.Message { return &eventsv1.StockChanged{} },
	events.TopicProductCatalog:  func() proto.Message { return &eventsv1.ProductUpserted{} },
	events.TopicStockSyncDLQ:    func() proto.Message { return &eventsv1.DeadLetter{} },
}

// Event is one Kafka record as the browser sees it.
type Event struct {
	Seq       int64           `json:"seq"`
	Time      time.Time       `json:"time"`
	Topic     string          `json:"topic"`
	Partition int             `json:"partition"`
	Offset    int64           `json:"offset"`
	Key       string          `json:"key"`
	Type      string          `json:"type"`
	Bytes     int             `json:"bytes"`
	Payload   json.RawMessage `json:"payload"`
}

// Hub keeps the last events and fans new ones out to the connected browsers.
type Hub struct {
	mu      sync.Mutex
	seq     int64
	history []Event
	keep    int
	subs    map[chan Event]struct{}
}

// NewHub creates a hub that remembers the last keep events.
func NewHub(keep int) *Hub {
	return &Hub{keep: keep, subs: map[chan Event]struct{}{}}
}

func (h *Hub) publish(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.seq++
	e.Seq = h.seq
	h.history = append(h.history, e)
	if len(h.history) > h.keep {
		h.history = h.history[len(h.history)-h.keep:]
	}
	for ch := range h.subs {
		select {
		case ch <- e:
		default: // a slow browser loses events instead of blocking the tail
		}
	}
}

// ServeSSE streams events: first the recent history, then live ones.
func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan Event, 256)
	h.mu.Lock()
	backlog := append([]Event(nil), h.history...)
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.subs, ch)
		h.mu.Unlock()
	}()

	send := func(name string, v any) bool {
		b, _ := json.Marshal(v)
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, b); err != nil {
			return false
		}
		fl.Flush()
		return true
	}
	if !send("history", backlog) {
		return
	}
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case e := <-ch:
			if !send("event", e) {
				return
			}
		case <-ping.C:
			if !send("ping", time.Now().UTC()) {
				return
			}
		}
	}
}

// Tail reads every partition of every topic from the end (no consumer group:
// the console only watches, it must not take partitions from real consumers).
func Tail(ctx context.Context, brokers []string, hub *Hub) {
	var parts []kafka.Partition
	for ctx.Err() == nil {
		p, err := readPartitions(ctx, brokers)
		if err == nil && len(p) > 0 {
			parts = p
			break
		}
		slog.Warn("waiting for kafka metadata", "err", err)
		retry.Sleep(ctx, 2*time.Second)
	}
	var wg sync.WaitGroup
	for _, p := range parts {
		wg.Go(func() { tailPartition(ctx, brokers, p.Topic, p.ID, hub) })
	}
	slog.Info("tailing kafka", "partitions", len(parts))
	wg.Wait()
}

func tailPartition(ctx context.Context, brokers []string, topic string, partition int, hub *Hub) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		Partition:      partition,
		MinBytes:       1,
		MaxBytes:       5e6,
		MaxWait:        2 * time.Second, // an event ends the wait at once
		ReadBackoffMin: 50 * time.Millisecond,
		ReadBackoffMax: time.Second,
	})
	defer r.Close()
	_ = r.SetOffset(kafka.LastOffset)
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			retry.Sleep(ctx, time.Second)
			continue
		}
		hub.publish(decode(m))
	}
}

func decode(m kafka.Message) Event {
	e := Event{Time: m.Time.UTC(), Topic: m.Topic, Partition: m.Partition, Offset: m.Offset,
		Key: string(m.Key), Type: kafkax.Header(m, kafkax.HeaderEventType), Bytes: len(m.Value)}
	if mk, ok := Topics[m.Topic]; ok {
		msg := mk()
		if err := proto.Unmarshal(m.Value, msg); err == nil {
			if b, err := (protojson.MarshalOptions{UseProtoNames: false}).Marshal(msg); err == nil {
				e.Payload = b
			}
		}
	}
	if e.Payload == nil {
		e.Payload = json.RawMessage(`{"error":"cannot decode"}`)
	}
	return e
}

func readPartitions(ctx context.Context, brokers []string) ([]kafka.Partition, error) {
	var lastErr error
	for _, b := range brokers {
		d := kafka.Dialer{Timeout: 2 * time.Second}
		conn, err := d.DialContext(ctx, "tcp", b)
		if err != nil {
			lastErr = err
			continue
		}
		names := make([]string, 0, len(Topics))
		for t := range Topics {
			names = append(names, t)
		}
		p, err := conn.ReadPartitions(names...)
		conn.Close()
		if err != nil {
			lastErr = err
			continue
		}
		return p, nil
	}
	return nil, lastErr
}

// BrokerState is one broker as seen by the console.
type BrokerState struct {
	Addr string `json:"addr"`
	ID   int    `json:"id"`
	Up   bool   `json:"up"`
}

// PartitionState shows who leads a partition and which replicas are in sync.
type PartitionState struct {
	ID       int   `json:"id"`
	Leader   int   `json:"leader"`
	Replicas []int `json:"replicas"`
	ISR      []int `json:"isr"`
}

// KafkaStatus reports broker liveness and partition leaders / ISR, so the
// console can show what happens when a broker is stopped.
func KafkaStatus(brokers []string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		out := map[string]any{}
		states := make([]BrokerState, len(brokers))
		for i, b := range brokers {
			states[i] = BrokerState{Addr: b, ID: -1}
			c, err := net.DialTimeout("tcp", b, time.Second)
			if err == nil {
				c.Close()
				states[i].Up = true
			}
		}
		parts, err := readPartitions(ctx, brokers)
		if err != nil {
			out["error"] = err.Error()
		}
		topics := map[string][]PartitionState{}
		for _, p := range parts {
			ps := PartitionState{ID: p.ID, Leader: p.Leader.ID}
			for _, b := range p.Replicas {
				ps.Replicas = append(ps.Replicas, b.ID)
			}
			for _, b := range p.Isr {
				ps.ISR = append(ps.ISR, b.ID)
			}
			topics[p.Topic] = append(topics[p.Topic], ps)
			for _, b := range append(p.Replicas, p.Leader) {
				for i := range states {
					if net.JoinHostPort(b.Host, fmt.Sprint(b.Port)) == states[i].Addr {
						states[i].ID = b.ID
					}
				}
			}
		}
		for _, list := range topics {
			slices.SortFunc(list, func(a, b PartitionState) int { return a.ID - b.ID })
		}
		out["brokers"] = states
		out["topics"] = topics
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}
}
