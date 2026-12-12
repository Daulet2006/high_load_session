package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"omnistock/pkg/pgxx"
	"omnistock/services/inventory-service/internal/store"
)

// POS (offline till) sale: an immediate, synchronous sale. It is also the
// live demo of isolation levels and race conditions. Four implementations of
// "sell qty if enough stock":
//
//	naive        READ COMMITTED, read-modify-write    -> LOST UPDATE, oversell
//	atomic       one conditional UPDATE               -> correct
//	for_update   SELECT ... FOR UPDATE, then UPDATE   -> correct (pessimistic lock)
//	serializable read-modify-write in SERIALIZABLE    -> correct, PostgreSQL aborts
//	             with 40001 on conflict and we retry     (optimistic, SSI)
const (
	ModeNaive        = "naive"
	ModeAtomic       = "atomic"
	ModeForUpdate    = "for_update"
	ModeSerializable = "serializable"
)

// ErrBadMode is returned for an unknown mode.
var ErrBadMode = errors.New("mode must be one of naive, atomic, for_update, serializable")

// SaleResult is returned by Sell.
type SaleResult struct {
	Mode      string `json:"mode"`
	SKU       string `json:"sku"`
	Available int32  `json:"available"`
	Attempts  int    `json:"attempts"`
	Shard     int    `json:"shard"`
}

// Sell performs a POS sale with the chosen concurrency-control strategy.
func (s *Service) Sell(ctx context.Context, sku string, qty int32, mode string) (SaleResult, error) {
	sh := s.shardOf(sku)
	res := SaleResult{Mode: mode, SKU: sku, Attempts: 1, Shard: sh.ID}
	record := func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO pos_sales (sku, qty, mode) VALUES ($1, $2, $3)`, sku, qty, mode)
		return err
	}

	switch mode {
	case ModeAtomic:
		err := pgxx.InTx(ctx, sh.Pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
			row, err := store.ApplyDelta(ctx, tx, sku, store.Delta{Available: -qty, Sold: qty, Reason: "POS_SALE"})
			if err != nil {
				return err
			}
			res.Available = row.Available
			return record(tx)
		})
		return res, err

	case ModeNaive, ModeForUpdate:
		lock := ""
		if mode == ModeForUpdate {
			lock = " FOR UPDATE" // other buyers of this sku wait here until we commit
		}
		err := pgxx.InTx(ctx, sh.Pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
			return readModifyWrite(ctx, tx, sku, qty, lock, &res, record)
		})
		return res, err

	case ModeSerializable:
		attempts, err := pgxx.Serializable(ctx, sh.Pool, func(tx pgx.Tx) error {
			return readModifyWrite(ctx, tx, sku, qty, "", &res, record)
		})
		res.Attempts = attempts
		return res, err
	}
	return res, ErrBadMode
}

// readModifyWrite reads the counters into the application, checks them, and
// writes the computed values back. Without a lock or SERIALIZABLE, two
// concurrent sales both read available=5 and both write 4: one sale is lost
// from the counter although both pos_sales rows exist.
func readModifyWrite(ctx context.Context, tx pgx.Tx, sku string, qty int32, lock string,
	res *SaleResult, record func(pgx.Tx) error) error {
	var avail, sold int32
	var version int64
	var warehouse string
	var received, reserved int32
	err := tx.QueryRow(ctx, `SELECT available, sold, version, warehouse, received, reserved
		FROM stock WHERE sku = $1`+lock, sku).Scan(&avail, &sold, &version, &warehouse, &received, &reserved)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrNotFound
	}
	if err != nil {
		return err
	}
	if avail < qty {
		return store.ErrInsufficient
	}
	time.Sleep(5 * time.Millisecond) // "business logic" between read and write widens the race window
	row := store.StockRow{SKU: sku, Warehouse: warehouse, Received: received, Reserved: reserved,
		Available: avail - qty, Sold: sold + qty, Version: version + 1}
	if _, err := tx.Exec(ctx, `UPDATE stock SET available = $2, sold = $3, version = $4, updated_at = now()
		WHERE sku = $1`, sku, row.Available, row.Sold, row.Version); err != nil {
		return err
	}
	res.Available = row.Available
	if err := store.EnqueueStockChanged(ctx, tx, row); err != nil {
		return err
	}
	return record(tx)
}

// Audit compares what the counters say with what really happened.
type Audit struct {
	SKU          string `json:"sku"`
	Received     int32  `json:"received"`
	Available    int32  `json:"available"`
	Reserved     int32  `json:"reserved"`
	SoldCounter  int32  `json:"soldCounter"`
	PosSales     int64  `json:"posSalesRows"`
	OrderSales   int64  `json:"committedOrderQty"`
	RealSold     int64  `json:"realSold"`
	Oversold     int64  `json:"oversold"`
	LostUpdates  int64  `json:"lostUpdates"`
	InvariantsOK bool   `json:"invariantsOk"`
}

// Audit checks invariants for one sku:
//   - received = available + reserved + sold
//   - real items sold (pos rows + committed orders) = sold counter <= received
func (s *Service) Audit(ctx context.Context, sku string) (Audit, error) {
	a := Audit{SKU: sku}
	err := s.shardOf(sku).Pool.QueryRow(ctx, `
		SELECT s.received, s.available, s.reserved, s.sold,
		       (SELECT COALESCE(SUM(qty), 0) FROM pos_sales WHERE sku = $1),
		       (SELECT COALESCE(SUM(qty), 0) FROM reservations WHERE sku = $1 AND status = 'COMMITTED')
		FROM stock s WHERE s.sku = $1`, sku).Scan(
		&a.Received, &a.Available, &a.Reserved, &a.SoldCounter, &a.PosSales, &a.OrderSales)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, store.ErrNotFound
	}
	if err != nil {
		return a, fmt.Errorf("audit: %w", err)
	}
	a.RealSold = a.PosSales + a.OrderSales
	a.LostUpdates = a.RealSold - int64(a.SoldCounter)
	if over := a.RealSold - int64(a.Received); over > 0 {
		a.Oversold = over
	}
	a.InvariantsOK = a.LostUpdates == 0 && a.Oversold == 0 &&
		a.Received == a.Available+a.Reserved+a.SoldCounter
	return a, nil
}
