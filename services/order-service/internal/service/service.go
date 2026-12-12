// Package service implements order placement and the saga orchestrator.
package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/events"
	"omnistock/pkg/inbox"
	"omnistock/pkg/outbox"
	"omnistock/pkg/pgxx"
	"omnistock/services/order-service/internal/invclient"
	"omnistock/services/order-service/internal/saga"
	"omnistock/services/order-service/internal/store"
)

const producer = "order-service"

// Errors returned to the API layer.
var (
	ErrValidation          = errors.New("validation failed")
	ErrOutOfStock          = errors.New("out of stock")
	ErrIdempotencyMismatch = errors.New("Idempotency-Key was already used with a different request")
)

// Service is the order application layer.
type Service struct {
	st  *store.Store
	inv *invclient.Client
}

// New creates the service.
func New(st *store.Store, inv *invclient.Client) *Service { return &Service{st: st, inv: inv} }

// CreateRequest is the input of CreateOrder.
type CreateRequest struct {
	Channel  string `json:"channel"`
	Customer string `json:"customer"`
	Items    []struct {
		SKU string `json:"sku"`
		Qty int32  `json:"qty"`
	} `json:"items"`
}

// CreateResult is the output of CreateOrder.
type CreateResult struct {
	Order    *store.Order
	Replayed bool   // true if the Idempotency-Key was seen before
	WriteLSN string // WAL position after the commit (for read-your-writes)
}

var channels = map[string]eventsv1.Channel{
	"KASPI": eventsv1.Channel_CHANNEL_KASPI,
	"SITE":  eventsv1.Channel_CHANNEL_SITE,
	"POS":   eventsv1.Channel_CHANNEL_POS,
}

// CreateOrder places an order. Steps:
//  1. idempotency: a known key returns the stored order;
//  2. synchronous gRPC call to inventory for prices and a fast availability
//     pre-check (cheap rejection during a flash sale);
//  3. ONE local transaction: idempotency key + order + items + history +
//     OrderCreated in the outbox. The reservation itself happens
//     asynchronously in inventory-service, which is the source of truth.
func (s *Service) CreateOrder(ctx context.Context, key string, req CreateRequest) (*CreateResult, error) {
	if err := validate(&req); err != nil {
		return nil, err
	}
	hash := requestHash(req)
	if res, err := s.replay(ctx, s.st.Primary, key, hash); res != nil || err != nil {
		return res, err
	}

	skus := make([]string, len(req.Items))
	for i, it := range req.Items {
		skus[i] = it.SKU
	}
	products, err := s.inv.GetProducts(ctx, skus)
	if err != nil {
		return nil, fmt.Errorf("inventory unavailable: %w", err)
	}
	bySKU := map[string]int{}
	for i, p := range products {
		bySKU[p.Sku] = i
	}
	o := &store.Order{ID: uuid.NewString(), Channel: req.Channel, Customer: req.Customer, Status: saga.Pending}
	for _, it := range req.Items {
		i, ok := bySKU[it.SKU]
		if !ok {
			return nil, fmt.Errorf("%w: unknown sku %s", ErrValidation, it.SKU)
		}
		if products[i].Available < it.Qty {
			return nil, fmt.Errorf("%w: %s has %d available", ErrOutOfStock, it.SKU, products[i].Available)
		}
		o.Items = append(o.Items, store.Item{SKU: it.SKU, Qty: it.Qty, PriceKZT: products[i].PriceKzt})
		o.TotalKZT += int64(it.Qty) * products[i].PriceKzt
	}

	var replayed *CreateResult
	err = pgxx.InTx(ctx, s.st.Primary, pgx.ReadCommitted, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (key, request_hash, order_id)
			VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING`, key, hash, o.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 { // a concurrent request with the same key won the race
			replayed, err = s.replay(ctx, tx, key, hash)
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO orders (id, channel, customer, status, total_kzt)
			VALUES ($1, $2, $3, $4, $5) RETURNING version, created_at, updated_at`,
			o.ID, o.Channel, o.Customer, o.Status, o.TotalKZT).Scan(&o.Version, &o.CreatedAt, &o.UpdatedAt); err != nil {
			return err
		}
		for _, it := range o.Items {
			if _, err := tx.Exec(ctx, `INSERT INTO order_items (order_id, sku, qty, price_kzt) VALUES ($1, $2, $3, $4)`,
				o.ID, it.SKU, it.Qty, it.PriceKZT); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO order_history (order_id, to_status, cause) VALUES ($1, $2, $3)`,
			o.ID, saga.Pending, "created via "+o.Channel); err != nil {
			return err
		}
		return enqueueOrderEvent(ctx, tx, o.ID, &eventsv1.OrderEvent{Payload: &eventsv1.OrderEvent_Created{
			Created: &eventsv1.OrderCreated{Channel: channels[o.Channel], Customer: o.Customer,
				Items: protoItems(o.Items), TotalKzt: o.TotalKZT}}})
	})
	if err != nil {
		return nil, err
	}
	if replayed != nil {
		return replayed, nil
	}
	res := &CreateResult{Order: o}
	// WAL position after our commit: a replica that has replayed up to here
	// is guaranteed to contain this order.
	_ = s.st.Primary.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&res.WriteLSN)
	slog.Info("order created", "orderId", o.ID, "channel", o.Channel, "total", o.TotalKZT)
	return res, nil
}

func (s *Service) replay(ctx context.Context, q store.Querier, key, hash string) (*CreateResult, error) {
	var storedHash, orderID string
	err := q.QueryRow(ctx, `SELECT request_hash, order_id::text FROM idempotency_keys WHERE key = $1`, key).
		Scan(&storedHash, &orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if storedHash != hash {
		return nil, ErrIdempotencyMismatch
	}
	o, err := store.GetOrder(ctx, q, orderID, false)
	if err != nil {
		return nil, err
	}
	return &CreateResult{Order: o, Replayed: true}, nil
}

func validate(req *CreateRequest) error {
	req.Channel = strings.ToUpper(req.Channel)
	if _, ok := channels[req.Channel]; !ok {
		return fmt.Errorf("%w: channel must be KASPI, SITE or POS", ErrValidation)
	}
	if req.Customer == "" || len(req.Items) == 0 || len(req.Items) > 50 {
		return fmt.Errorf("%w: customer and 1..50 items required", ErrValidation)
	}
	seen := map[string]bool{}
	for _, it := range req.Items {
		if it.SKU == "" || it.Qty <= 0 || seen[it.SKU] {
			return fmt.Errorf("%w: each item needs a unique sku and qty > 0", ErrValidation)
		}
		seen[it.SKU] = true
	}
	return nil
}

func requestHash(req CreateRequest) string {
	items := slices.Clone(req.Items)
	slices.SortFunc(items, func(a, b struct {
		SKU string `json:"sku"`
		Qty int32  `json:"qty"`
	}) int {
		return strings.Compare(a.SKU, b.SKU)
	})
	req.Items = items
	b, _ := json.Marshal(req)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func protoItems(items []store.Item) []*eventsv1.OrderItem {
	out := make([]*eventsv1.OrderItem, len(items))
	for i, it := range items {
		out[i] = &eventsv1.OrderItem{Sku: it.SKU, Qty: it.Qty, PriceKzt: it.PriceKZT}
	}
	return out
}

func enqueueOrderEvent(ctx context.Context, tx pgx.Tx, orderID string, ev *eventsv1.OrderEvent) error {
	ev.Meta, ev.OrderId = events.NewMeta(producer), orderID
	return outbox.Enqueue(ctx, tx, events.TopicOrderEvents, orderID, ev)
}

func enqueuePaymentCommand(ctx context.Context, tx pgx.Tx, orderID string, cmd *eventsv1.PaymentCommand) error {
	cmd.Meta, cmd.OrderId = events.NewMeta(producer), orderID
	return outbox.Enqueue(ctx, tx, events.TopicPaymentCommands, orderID, cmd)
}

// ------------------------------------------------------------ orchestrator

// Incoming is a saga event decoded from Kafka.
type Incoming struct {
	EventID   string
	Topic     string
	OrderID   string
	Event     saga.Event
	Detail    string // reason / sku, for the history
	PaymentID string
}

// Apply runs one saga step in ONE local transaction:
//
//	inbox de-dup  ->  lock order row (FOR UPDATE)  ->  saga.Decide
//	->  UPDATE status + history  ->  commands/events into the outbox
//
// Either all of it commits or none: the state change and the messages it
// causes can never diverge.
func (s *Service) Apply(ctx context.Context, in Incoming) error {
	return pgxx.InTx(ctx, s.st.Primary, pgx.ReadCommitted, func(tx pgx.Tx) error {
		first, err := inbox.FirstTime(ctx, tx, in.EventID, in.Topic)
		if err != nil || !first {
			if !first {
				slog.Info("duplicate event skipped", "eventId", in.EventID, "orderId", in.OrderID)
			}
			return err
		}
		o, err := store.GetOrder(ctx, tx, in.OrderID, true)
		if errors.Is(err, store.ErrNotFound) {
			slog.Warn("event for unknown order ignored", "orderId", in.OrderID)
			return nil
		}
		if err != nil {
			return err
		}
		d := saga.Decide(o.Status, in.Event)
		if d.To == "" && d.Refund == "" && len(d.Actions) == 0 {
			slog.Info("saga: no transition", "orderId", o.ID, "status", o.Status, "event", in.Event.String())
			return nil
		}
		cause := in.Event.String()
		if in.Detail != "" {
			cause += ": " + in.Detail
		}
		to := o.Status
		if d.To != "" {
			to = d.To
		}
		if _, err := tx.Exec(ctx, `UPDATE orders SET status = $2,
				cancel_reason = COALESCE(NULLIF($3, ''), cancel_reason),
				refund_status = COALESCE(NULLIF($4, ''), refund_status),
				payment_id    = COALESCE(NULLIF($5, ''), payment_id),
				version = version + 1, updated_at = now()
			WHERE id = $1`, o.ID, to, d.Reason, d.Refund, in.PaymentID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO order_history (order_id, from_status, to_status, cause)
			VALUES ($1, $2, $3, $4)`, o.ID, o.Status, to, cause); err != nil {
			return err
		}
		for _, a := range d.Actions {
			if err := s.emit(ctx, tx, o, a, d.Reason); err != nil {
				return err
			}
		}
		slog.Info("[SAGA] transition", "orderId", o.ID, "from", o.Status, "to", to,
			"event", in.Event.String(), "actions", len(d.Actions))
		return nil
	})
}

func (s *Service) emit(ctx context.Context, tx pgx.Tx, o *store.Order, a saga.Action, reason string) error {
	switch a {
	case saga.RequestPayment:
		return enqueuePaymentCommand(ctx, tx, o.ID, &eventsv1.PaymentCommand{Payload: &eventsv1.PaymentCommand_Request{
			Request: &eventsv1.RequestPayment{Customer: o.Customer, AmountKzt: o.TotalKZT}}})
	case saga.RequestRefund:
		return enqueuePaymentCommand(ctx, tx, o.ID, &eventsv1.PaymentCommand{Payload: &eventsv1.PaymentCommand_Refund{
			Refund: &eventsv1.RequestRefund{Reason: reason}}})
	case saga.PublishConfirmed:
		return enqueueOrderEvent(ctx, tx, o.ID, &eventsv1.OrderEvent{Payload: &eventsv1.OrderEvent_Confirmed{
			Confirmed: &eventsv1.OrderConfirmed{Items: protoItems(o.Items)}}})
	case saga.PublishCancelled:
		return enqueueOrderEvent(ctx, tx, o.ID, &eventsv1.OrderEvent{Payload: &eventsv1.OrderEvent_Cancelled{
			Cancelled: &eventsv1.OrderCancelled{Reason: reason, Items: protoItems(o.Items)}}})
	}
	return fmt.Errorf("unknown action %d", a)
}
