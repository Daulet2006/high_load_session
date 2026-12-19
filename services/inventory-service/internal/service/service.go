// Package service holds the use cases: one local transaction per shard, compensation across shards.
package service

// DB: transactions for reserve, commit, release

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "omnistock/inventory-service/internal/gen/omnistock/events/v1"
	"omnistock/inventory-service/internal/pgxx"
	"omnistock/inventory-service/internal/shard"
	"omnistock/inventory-service/internal/store"
)

type Service struct {
	shards    []*store.Shard
	router    *shard.Router
	holdTTL   time.Duration
	warehouse string
	instance  string
}

func New(shards []*store.Shard, holdTTL time.Duration, warehouse, instance string) *Service {
	return &Service{shards: shards, router: shard.NewRouter(len(shards)),
		holdTTL: holdTTL, warehouse: warehouse, instance: instance}
}

func (s *Service) Router() *shard.Router { return s.router }

func (s *Service) Shards() []*store.Shard { return s.shards }

func (s *Service) shardOf(sku string) *store.Shard { return s.shards[s.router.ShardOf(sku)] }

// ReadCommitted: row locks and conditional UPDATEs keep stock correct.
func (s *Service) tx(ctx context.Context, sh *store.Shard, fn func(pgx.Tx) error) error {
	return pgxx.InTx(ctx, sh.Pool, pgx.ReadCommitted, fn)
}

type Item struct {
	SKU string
	Qty int32
}

func skuOf(i Item) string { return i.SKU }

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

// Scatter/gather: category is not the shard key, so every shard is asked.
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

type shardOutcome int

const (
	outcomeOK shardOutcome = iota
	outcomeAlreadyFailed
	outcomeInsufficient
)

type errInsufficient struct{ sku string }

func (e errInsufficient) Error() string { return "insufficient stock for " + e.sku }

// Reserve holds stock in one local transaction per shard, in shard order;
// on failure earlier shards are released. A re-delivery finds its reservation rows and skips them.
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

// REJECTED marker makes a re-delivered event repeat the same failure.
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

// Release returns held or sold stock; rows in other states are skipped.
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

// Commit turns held stock into sold; if the hold expired it retakes stock or emits StockCommitFailed.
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

const fenceResource = "reservation-expirer"

// Run only by the elected leader; every write carries its fencing token.
func (s *Service) ExpireOnce(ctx context.Context, token int64) (int, error) {
	total := 0
	for _, sh := range s.shards {
		n := 0
		err := s.tx(ctx, sh, func(tx pgx.Tx) error {
			// The fence check fails this transaction if a newer leader has written.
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
