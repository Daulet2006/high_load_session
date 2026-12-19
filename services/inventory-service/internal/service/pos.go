package service

// DB: till sales, table pos_sales

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"omnistock/inventory-service/internal/pgxx"
	"omnistock/inventory-service/internal/store"
)

// POS sale modes: naive loses updates; atomic, for_update and serializable stay correct.
const (
	ModeNaive        = "naive"
	ModeAtomic       = "atomic"
	ModeForUpdate    = "for_update"
	ModeSerializable = "serializable"
)

var ErrBadMode = errors.New("mode must be one of naive, atomic, for_update, serializable")

type SaleResult struct {
	Mode      string `json:"mode"`
	SKU       string `json:"sku"`
	Available int32  `json:"available"`
	Attempts  int    `json:"attempts"`
	Shard     int    `json:"shard"`
}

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

// Read-modify-write: two concurrent sales read the same value and one update is lost.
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

// Audit checks received = available + reserved + sold, and sold counter = real sales.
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
