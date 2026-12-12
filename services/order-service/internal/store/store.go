// Package store is the persistence layer of order-service. Writes always go
// to the primary. Reads can go to the streaming replica.
package store

import (
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"omnistock/pkg/inbox"
	"omnistock/pkg/outbox"
)

//go:embed schema.sql
var schemaSQL string

// ErrNotFound is returned when an order does not exist (on the node asked).
var ErrNotFound = errors.New("order not found")

// Store holds the two connection pools.
type Store struct {
	Primary *pgxpool.Pool
	Replica *pgxpool.Pool
}

// Migrate creates the schema on the primary.
func (s *Store) Migrate(ctx context.Context) error {
	for _, ddl := range []string{schemaSQL, outbox.Schema, inbox.Schema} {
		if _, err := s.Primary.Exec(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

// Item is an order line.
type Item struct {
	SKU      string `json:"sku"`
	Qty      int32  `json:"qty"`
	PriceKZT int64  `json:"priceKzt"`
}

// Order is the aggregate.
type Order struct {
	ID           string    `json:"id"`
	Channel      string    `json:"channel"`
	Customer     string    `json:"customer"`
	Status       string    `json:"status"`
	TotalKZT     int64     `json:"totalKzt"`
	CancelReason *string   `json:"cancelReason,omitempty"`
	RefundStatus *string   `json:"refundStatus,omitempty"`
	PaymentID    *string   `json:"paymentId,omitempty"`
	Version      int       `json:"version"`
	CreatedAt    time.Time `json:"createdAt"`
	UpdatedAt    time.Time `json:"updatedAt"`
	Items        []Item    `json:"items,omitempty"`
}

// Querier is satisfied by pools and transactions.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const orderCols = `id::text, channel, customer, status, total_kzt, cancel_reason, refund_status,
	payment_id, version, created_at, updated_at`

func scanOrder(row pgx.Row) (*Order, error) {
	o := &Order{}
	err := row.Scan(&o.ID, &o.Channel, &o.Customer, &o.Status, &o.TotalKZT, &o.CancelReason,
		&o.RefundStatus, &o.PaymentID, &o.Version, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return o, err
}

// GetOrder loads an order with its items. lock=true adds FOR UPDATE (tx only).
func GetOrder(ctx context.Context, q Querier, id string, lock bool) (*Order, error) {
	sql := `SELECT ` + orderCols + ` FROM orders WHERE id = $1`
	if lock {
		sql += ` FOR UPDATE`
	}
	o, err := scanOrder(q.QueryRow(ctx, sql, id))
	if err != nil {
		return nil, err
	}
	rows, err := q.Query(ctx, `SELECT sku, qty, price_kzt FROM order_items WHERE order_id = $1 ORDER BY sku`, id)
	if err != nil {
		return nil, err
	}
	o.Items, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Item])
	return o, err
}

// ListFilter is the input of ListOrders.
type ListFilter struct {
	Status, Customer, Channel string
	Limit                     int
	// Keyset pagination cursor: created_at and id of the last row seen.
	AfterCreated *time.Time
	AfterID      string
}

// ListOrders uses keyset pagination: "WHERE (created_at, id) < (cursor)"
// instead of OFFSET, so page 1000 costs the same as page 1.
func ListOrders(ctx context.Context, q Querier, f ListFilter) ([]*Order, error) {
	rows, err := q.Query(ctx, `SELECT `+orderCols+` FROM orders
		WHERE ($1 = '' OR status = $1) AND ($2 = '' OR customer = $2) AND ($3 = '' OR channel = $3)
		  AND ($4::timestamptz IS NULL OR (created_at, id) < ($4, $5::uuid))
		ORDER BY created_at DESC, id DESC LIMIT $6`,
		f.Status, f.Customer, f.Channel, f.AfterCreated, nullUUID(f.AfterID), f.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*Order, error) { return scanOrder(r) })
}

func nullUUID(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// History returns the status timeline of an order.
func History(ctx context.Context, q Querier, id string) ([]map[string]any, error) {
	rows, err := q.Query(ctx, `SELECT COALESCE(from_status, ''), to_status, cause, at
		FROM order_history WHERE order_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (map[string]any, error) {
		var from, to, cause string
		var at time.Time
		err := r.Scan(&from, &to, &cause, &at)
		return map[string]any{"from": from, "to": to, "cause": cause, "at": at}, err
	})
}

// Stats aggregates orders by channel and status (GROUP BY ... ROLLUP).
func Stats(ctx context.Context, q Querier) ([]map[string]any, error) {
	rows, err := q.Query(ctx, `
		SELECT COALESCE(channel, 'ALL'), COALESCE(status, 'ALL'), count(*), COALESCE(sum(total_kzt), 0)
		FROM orders GROUP BY ROLLUP (channel, status) ORDER BY 1, 2`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (map[string]any, error) {
		var ch, st string
		var n, sum int64
		err := r.Scan(&ch, &st, &n, &sum)
		return map[string]any{"channel": ch, "status": st, "orders": n, "revenueKzt": sum}, err
	})
}
