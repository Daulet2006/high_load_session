package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Reservation statuses.
const (
	StatusActive    = "ACTIVE"    // stock is held for the order
	StatusCommitted = "COMMITTED" // order paid: held stock became sold
	StatusReleased  = "RELEASED"  // order cancelled: stock returned
	StatusExpired   = "EXPIRED"   // hold timed out: stock returned
	StatusRejected  = "REJECTED"  // marker: this order could not be reserved
)

// Reservation is one held line of an order.
type Reservation struct {
	OrderID   string
	SKU       string
	Qty       int32
	Status    string
	ExpiresAt time.Time
}

// LockOrderReservations returns the order's rows on this shard, locked
// FOR UPDATE so concurrent handlers of the same order are serialised.
func LockOrderReservations(ctx context.Context, tx pgx.Tx, orderID string) (map[string]Reservation, error) {
	rows, err := tx.Query(ctx, `
		SELECT order_id::text, sku, qty, status, expires_at FROM reservations
		WHERE order_id = $1 ORDER BY sku FOR UPDATE`, orderID)
	if err != nil {
		return nil, err
	}
	list, err := pgx.CollectRows(rows, scanReservation)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Reservation, len(list))
	for _, r := range list {
		out[r.SKU] = r
	}
	return out, nil
}

func scanReservation(row pgx.CollectableRow) (Reservation, error) {
	var r Reservation
	err := row.Scan(&r.OrderID, &r.SKU, &r.Qty, &r.Status, &r.ExpiresAt)
	return r, err
}

// InsertReservation creates a reservation row. ON CONFLICT DO NOTHING keeps it
// idempotent.
func InsertReservation(ctx context.Context, tx pgx.Tx, orderID, sku string, qty int32, status string, expiresAt time.Time) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO reservations (order_id, sku, qty, status, expires_at)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT (order_id, sku) DO NOTHING`,
		orderID, sku, qty, status, expiresAt)
	return err
}

// SetStatus moves a reservation to a new status.
func SetStatus(ctx context.Context, tx pgx.Tx, orderID, sku, status string) error {
	_, err := tx.Exec(ctx, `UPDATE reservations SET status = $3, updated_at = now()
		WHERE order_id = $1 AND sku = $2`, orderID, sku, status)
	return err
}

// LockExpired picks ACTIVE holds whose time is over. It uses the partial index
// reservations_active_expiry_idx. SKIP LOCKED: rows being handled by an order
// event right now are skipped and retried on the next tick.
func LockExpired(ctx context.Context, tx pgx.Tx, limit int) ([]Reservation, error) {
	rows, err := tx.Query(ctx, `
		SELECT order_id::text, sku, qty, status, expires_at FROM reservations
		WHERE status = 'ACTIVE' AND expires_at < now()
		ORDER BY expires_at LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanReservation)
}

// CheckFence accepts the write only if token >= the highest token seen by this
// shard, and records it. The UPDATE also locks the fence row until commit, so
// two "leaders" can never run the expirer on one shard at the same time.
func CheckFence(ctx context.Context, tx pgx.Tx, resource string, token int64, holder string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE leader_fence SET token = $2, holder = $3, updated_at = now()
		WHERE resource = $1 AND token <= $2`, resource, token, holder)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return nil
}

// FenceToken returns the highest token stored for resource.
func FenceToken(ctx context.Context, tx pgx.Tx, resource string) (int64, string, error) {
	var t int64
	var holder *string
	err := tx.QueryRow(ctx, `SELECT token, holder FROM leader_fence WHERE resource = $1`, resource).Scan(&t, &holder)
	h := ""
	if holder != nil {
		h = *holder
	}
	return t, h, err
}
