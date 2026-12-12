// Package service holds the use cases of inventory-service. It decides the
// transaction boundaries: one local ACID transaction per shard, and
// compensation across shards (there is no cross-shard transaction).
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/pgxx"
	"omnistock/services/inventory-service/internal/shard"
	"omnistock/services/inventory-service/internal/store"
)

// Service is the inventory application layer.
type Service struct {
	shards    []*store.Shard
	router    *shard.Router
	holdTTL   time.Duration
	warehouse string
	instance  string
}

// New creates the service.
func New(shards []*store.Shard, holdTTL time.Duration, warehouse, instance string) *Service {
	return &Service{shards: shards, router: shard.NewRouter(len(shards)),
		holdTTL: holdTTL, warehouse: warehouse, instance: instance}
}

// Router exposes the shard router.
func (s *Service) Router() *shard.Router { return s.router }

// Shards exposes the shards.
func (s *Service) Shards() []*store.Shard { return s.shards }

func (s *Service) shardOf(sku string) *store.Shard { return s.shards[s.router.ShardOf(sku)] }

func (s *Service) tx(ctx context.Context, sh *store.Shard, fn func(pgx.Tx) error) error {
	return pgxx.InTx(ctx, sh.Pool, pgx.ReadCommitted, fn)
}

// Item is one order line.
type Item struct {
	SKU string
	Qty int32
}

func skuOf(i Item) string { return i.SKU }

// ------------------------------------------------------------------ products

// CreateProduct stores a product and its initial stock on the owning shard.
func (s *Service) CreateProduct(ctx context.Context, p *store.Product, initial int32) error {
	sh := s.shardOf(p.SKU)
	p.Shard = sh.ID
	if p.Attributes == nil {
		p.Attributes = map[string]string{}
	}
	return s.tx(ctx, sh, func(tx pgx.Tx) error {
		if err := store.UpsertProduct(ctx, tx, p, s.warehouse); err != nil {
			return err
		}
		if initial > 0 {
			row, err := store.ApplyDelta(ctx, tx, p.SKU, store.Delta{Available: initial, Received: initial, Reason: "INITIAL"})
			if err != nil {
				return err
			}
			p.Stock = &row
		}
		return nil
	})
}

// Restock adds received goods.
func (s *Service) Restock(ctx context.Context, sku string, qty int32) (store.StockRow, error) {
	var row store.StockRow
	err := s.tx(ctx, s.shardOf(sku), func(tx pgx.Tx) error {
		var err error
		row, err = store.ApplyDelta(ctx, tx, sku, store.Delta{Available: qty, Received: qty, Reason: "RESTOCK"})
		if errors.Is(err, store.ErrInsufficient) {
			return store.ErrNotFound // the only way the UPDATE matches nothing with qty > 0
		}
		return err
	})
	return row, err
}

// GetProducts loads skus from their shards (one query per shard involved).
func (s *Service) GetProducts(ctx context.Context, skus []string) ([]*store.Product, error) {
	var out []*store.Product
	for _, g := range shard.Group(s.router, skus, func(x string) string { return x }) {
		ps, err := store.GetProducts(ctx, s.shards[g.Shard].Pool, g.Items)
		if err != nil {
			return nil, err
		}
		for _, p := range ps {
			p.Shard = g.Shard
		}
		out = append(out, ps...)
	}
	return out, nil
}

// SearchProducts is a scatter/gather query: category is not the shard key, so
// every shard is asked and the results are merged.
func (s *Service) SearchProducts(ctx context.Context, category string, attrs map[string]string, limit int) ([]*store.Product, error) {
	var out []*store.Product
	for _, sh := range s.shards {
		ps, err := store.SearchProducts(ctx, sh.Pool, category, attrs, limit)
		if err != nil {
			return nil, fmt.Errorf("shard %d: %w", sh.ID, err)
		}
		for _, p := range ps {
			p.Shard = sh.ID
		}
		out = append(out, ps...)
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// --------------------------------------------------------------- reservation

type shardOutcome int

const (
	outcomeOK shardOutcome = iota
	outcomeAlreadyFailed
	outcomeInsufficient
)

// errInsufficient carries the sku that could not be reserved.
type errInsufficient struct{ sku string }

func (e errInsufficient) Error() string { return "insufficient stock for " + e.sku }

// Reserve handles OrderCreated: it holds stock for every line of the order.
//
// The lines may live on different shards, and there is no transaction that
// spans shards. So the work is split into one local transaction per shard,
// executed in ascending shard order. If a later shard fails, the holds made on
// earlier shards are released again (compensation), like a mini saga.
//
// Idempotency without an inbox (an event touches several databases): the
// reservation rows themselves record what was done. A re-delivered event finds
// ACTIVE rows and skips them, or finds a final failure and repeats it.
// Exactly one outcome event (StockReserved / StockReservationFailed) is
// written to the outbox, atomically with the last change.
func (s *Service) Reserve(ctx context.Context, orderID string, items []Item) error {
	groups := shard.Group(s.router, items, skuOf)
	expiresAt := time.Now().Add(s.holdTTL)
	for i, g := range groups {
		last := i == len(groups)-1
		outcome, failedSKU, err := s.reserveOnShard(ctx, s.shards[g.Shard], orderID, g.Items, expiresAt, last)
		if err != nil {
			return err
		}
		switch outcome {
		case outcomeOK:
			continue
		case outcomeAlreadyFailed, outcomeInsufficient:
			slog.Info("reservation failed, compensating", "orderId", orderID, "sku", failedSKU, "shard", g.Shard)
			if err := s.release(ctx, orderID, groups, store.StatusReleased, "COMPENSATION"); err != nil {
				return err
			}
			return s.recordFailure(ctx, s.shards[g.Shard], orderID, failedSKU, g.Items)
		}
	}
	slog.Info("stock reserved", "orderId", orderID, "shards", len(groups), "expiresAt", expiresAt)
	return nil
}

func (s *Service) reserveOnShard(ctx context.Context, sh *store.Shard, orderID string, items []Item,
	expiresAt time.Time, emitSuccess bool) (shardOutcome, string, error) {
	outcome := outcomeOK
	failedSKU := ""
	err := s.tx(ctx, sh, func(tx pgx.Tx) error {
		existing, err := store.LockOrderReservations(ctx, tx, orderID)
		if err != nil {
			return err
		}
		for _, r := range existing {
			if r.Status == store.StatusReleased || r.Status == store.StatusExpired || r.Status == store.StatusRejected {
				outcome, failedSKU = outcomeAlreadyFailed, r.SKU
				return nil // decided earlier: no writes
			}
		}
		for _, it := range items {
			if _, done := existing[it.SKU]; done {
				continue // ACTIVE/COMMITTED: this line was reserved by an earlier delivery
			}
			_, err := store.ApplyDelta(ctx, tx, it.SKU, store.Delta{
				Available: -it.Qty, Reserved: it.Qty, Reason: "RESERVE", OrderID: orderID})
			if errors.Is(err, store.ErrInsufficient) {
				return errInsufficient{it.SKU} // rolls back this shard's transaction
			}
			if err != nil {
				return err
			}
			if err := store.InsertReservation(ctx, tx, orderID, it.SKU, it.Qty, store.StatusActive, expiresAt); err != nil {
				return err
			}
		}
		if emitSuccess {
			return store.EnqueueInventoryEvent(ctx, tx, &eventsv1.InventoryEvent{
				OrderId: orderID,
				Payload: &eventsv1.InventoryEvent_Reserved{Reserved: &eventsv1.StockReserved{
					ExpiresAt: timestamppb.New(expiresAt)}},
			})
		}
		return nil
	})
	var ins errInsufficient
	if errors.As(err, &ins) {
		return outcomeInsufficient, ins.sku, nil
	}
	return outcome, failedSKU, err
}

// recordFailure writes a REJECTED marker (so a re-delivery repeats the same
// decision even if stock was added meanwhile) and the failure event, atomically.
func (s *Service) recordFailure(ctx context.Context, sh *store.Shard, orderID, sku string, items []Item) error {
	var qty int32 = 1
	for _, it := range items {
		if it.SKU == sku {
			qty = it.Qty
		}
	}
	return s.tx(ctx, sh, func(tx pgx.Tx) error {
		if err := store.InsertReservation(ctx, tx, orderID, sku, qty, store.StatusRejected, time.Now()); err != nil {
			return err
		}
		return store.EnqueueInventoryEvent(ctx, tx, &eventsv1.InventoryEvent{
			OrderId: orderID,
			Payload: &eventsv1.InventoryEvent_ReservationFailed{ReservationFailed: &eventsv1.StockReservationFailed{
				Reason: "OUT_OF_STOCK", Sku: sku}},
		})
	})
}

// Release handles OrderCancelled (saga compensation): held or sold stock goes
// back to available. Rows in any other state are left alone, so a duplicate
// event changes nothing.
func (s *Service) Release(ctx context.Context, orderID string, items []Item) error {
	return s.release(ctx, orderID, shard.Group(s.router, items, skuOf), store.StatusReleased, "RELEASE")
}

func (s *Service) release(ctx context.Context, orderID string, groups []shard.GroupOf[Item], to, reason string) error {
	for _, g := range groups {
		err := s.tx(ctx, s.shards[g.Shard], func(tx pgx.Tx) error {
			existing, err := store.LockOrderReservations(ctx, tx, orderID)
			if err != nil {
				return err
			}
			for _, r := range existing {
				var d store.Delta
				switch r.Status {
				case store.StatusActive:
					d = store.Delta{Available: r.Qty, Reserved: -r.Qty}
				case store.StatusCommitted:
					d = store.Delta{Available: r.Qty, Sold: -r.Qty}
				default:
					continue
				}
				d.Reason, d.OrderID = reason, orderID
				if _, err := store.ApplyDelta(ctx, tx, r.SKU, d); err != nil {
					return err
				}
				if err := store.SetStatus(ctx, tx, orderID, r.SKU, to); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Commit handles OrderConfirmed: held stock becomes sold.
//
// Race: the hold may have expired just before the payment succeeded. Then we
// try to take the stock again from `available`. If that is impossible we
// publish StockCommitFailed and the order saga refunds the customer.
func (s *Service) Commit(ctx context.Context, orderID string, items []Item) error {
	for _, g := range shard.Group(s.router, items, skuOf) {
		err := s.tx(ctx, s.shards[g.Shard], func(tx pgx.Tx) error {
			existing, err := store.LockOrderReservations(ctx, tx, orderID)
			if err != nil {
				return err
			}
			for _, it := range g.Items {
				r, ok := existing[it.SKU]
				if ok && r.Status == store.StatusCommitted {
					continue // duplicate event
				}
				d := store.Delta{Reserved: -it.Qty, Sold: it.Qty, Reason: "COMMIT", OrderID: orderID}
				if !ok || r.Status != store.StatusActive {
					d = store.Delta{Available: -it.Qty, Sold: it.Qty, Reason: "COMMIT_AFTER_EXPIRY", OrderID: orderID}
				}
				_, err := store.ApplyDelta(ctx, tx, it.SKU, d)
				if errors.Is(err, store.ErrInsufficient) {
					slog.Warn("hold expired and stock is gone: commit failed", "orderId", orderID, "sku", it.SKU)
					return store.EnqueueInventoryEvent(ctx, tx, &eventsv1.InventoryEvent{
						OrderId: orderID,
						Payload: &eventsv1.InventoryEvent_CommitFailed{CommitFailed: &eventsv1.StockCommitFailed{
							Sku: it.SKU, Reason: "HOLD_EXPIRED_AND_SOLD_OUT"}},
					})
				}
				if err != nil {
					return err
				}
				if ok {
					err = store.SetStatus(ctx, tx, orderID, it.SKU, store.StatusCommitted)
				} else {
					err = store.InsertReservation(ctx, tx, orderID, it.SKU, it.Qty, store.StatusCommitted, time.Now())
				}
				if err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// ------------------------------------------------------------------ expirer

const fenceResource = "reservation-expirer"

// ExpireOnce releases holds whose TTL is over, on every shard. It is run only
// by the elected leader, and every write carries the leader's fencing token.
func (s *Service) ExpireOnce(ctx context.Context, token int64) (int, error) {
	total := 0
	for _, sh := range s.shards {
		n := 0
		err := s.tx(ctx, sh, func(tx pgx.Tx) error {
			if err := store.CheckFence(ctx, tx, fenceResource, token, s.instance); err != nil {
				return err
			}
			expired, err := store.LockExpired(ctx, tx, 200)
			if err != nil {
				return err
			}
			for _, r := range expired {
				if _, err := store.ApplyDelta(ctx, tx, r.SKU, store.Delta{
					Available: r.Qty, Reserved: -r.Qty, Reason: "EXPIRE", OrderID: r.OrderID, FencingToken: token,
				}); err != nil {
					return err
				}
				if err := store.SetStatus(ctx, tx, r.OrderID, r.SKU, store.StatusExpired); err != nil {
					return err
				}
				if err := store.EnqueueInventoryEvent(ctx, tx, &eventsv1.InventoryEvent{
					OrderId: r.OrderID,
					Payload: &eventsv1.InventoryEvent_Expired{Expired: &eventsv1.ReservationExpired{
						Sku: r.SKU, FencingToken: token}},
				}); err != nil {
					return err
				}
				slog.Info("[EXPIRED] hold released", "orderId", r.OrderID, "sku", r.SKU, "qty", r.Qty,
					"shard", sh.ID, "fencingToken", token)
			}
			n = len(expired)
			return nil
		})
		if err != nil {
			return total, fmt.Errorf("shard %d: %w", sh.ID, err)
		}
		total += n
	}
	return total, nil
}

// FenceStatus returns the stored fencing token per shard.
func (s *Service) FenceStatus(ctx context.Context) []map[string]any {
	var out []map[string]any
	for _, sh := range s.shards {
		_ = s.tx(ctx, sh, func(tx pgx.Tx) error {
			t, h, err := store.FenceToken(ctx, tx, fenceResource)
			out = append(out, map[string]any{"shard": sh.ID, "token": t, "holder": h, "err": errString(err)})
			return nil
		})
	}
	return out
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
