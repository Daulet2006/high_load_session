// Package store contains all SQL of inventory-service. Functions take a
// pgx.Tx so the caller decides the transaction boundaries.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/events"
	"omnistock/pkg/inbox"
	"omnistock/pkg/outbox"
)

//go:embed schema.sql
var schemaSQL string

const producer = "inventory-service"

// ErrInsufficient means the conditional UPDATE matched no row: not enough stock.
var ErrInsufficient = errors.New("insufficient stock")

// ErrNotFound means the sku does not exist on its shard.
var ErrNotFound = errors.New("not found")

// ErrFenced means a write carried a fencing token older than the newest leader's.
var ErrFenced = errors.New("fenced: stale leader token")

// Shard is one PostgreSQL database holding a subset of the skus.
type Shard struct {
	ID   int
	Name string
	Pool *pgxpool.Pool
}

// Migrate applies the schema and creates monthly partitions around now.
// An advisory lock serialises the DDL when several instances start together.
func (s *Shard) Migrate(ctx context.Context) error {
	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(4242)`); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(4242)`) //nolint:errcheck
	for _, ddl := range []string{schemaSQL, outbox.Schema, inbox.Schema} {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("migrate %s: %w", s.Name, err)
		}
	}
	// One partition per month: previous, current and the next 3.
	start := time.Now().UTC().AddDate(0, -1, 0)
	for i := 0; i < 5; i++ {
		from := time.Date(start.Year(), start.Month()+time.Month(i), 1, 0, 0, 0, 0, time.UTC)
		to := from.AddDate(0, 1, 0)
		ddl := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS stock_movements_%s PARTITION OF stock_movements
			FOR VALUES FROM ('%s') TO ('%s')`, from.Format("2006_01"), from.Format("2006-01-02"), to.Format("2006-01-02"))
		if _, err := conn.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("create partition: %w", err)
		}
	}
	return nil
}

// StockRow is the state of one sku after a change.
type StockRow struct {
	SKU       string `json:"sku"`
	Warehouse string `json:"warehouse"`
	Received  int32  `json:"received"`
	Available int32  `json:"available"`
	Reserved  int32  `json:"reserved"`
	Sold      int32  `json:"sold"`
	Version   int64  `json:"version"`
}

// Delta is a change of the stock counters.
type Delta struct {
	Available, Reserved, Sold, Received int32
	Reason                              string
	OrderID                             string // optional
	FencingToken                        int64  // optional
}

// ApplyDelta is the heart of the inventory: ONE atomic conditional UPDATE.
//
//	UPDATE stock SET available = available + d ... WHERE sku = $1 AND available + d >= 0
//
// The row lock taken by UPDATE serialises concurrent buyers of the same sku,
// and the WHERE clause re-checks the condition on the latest committed value.
// So there is no read-modify-write race (no lost update) even under the
// default READ COMMITTED isolation, and no overselling. If the condition does
// not hold, zero rows match and ErrInsufficient is returned.
//
// In the same transaction it appends an audit movement and a StockChanged
// event to the outbox.
func ApplyDelta(ctx context.Context, tx pgx.Tx, sku string, d Delta) (StockRow, error) {
	r := StockRow{SKU: sku}
	err := tx.QueryRow(ctx, `
		UPDATE stock SET
			available  = available + $2,
			reserved   = reserved  + $3,
			sold       = sold      + $4,
			received   = received  + $5,
			version    = version   + 1,
			updated_at = now()
		WHERE sku = $1 AND available + $2 >= 0 AND reserved + $3 >= 0 AND sold + $4 >= 0
		RETURNING warehouse, received, available, reserved, sold, version`,
		sku, d.Available, d.Reserved, d.Sold, d.Received,
	).Scan(&r.Warehouse, &r.Received, &r.Available, &r.Reserved, &r.Sold, &r.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrInsufficient
	}
	if err != nil {
		return r, err
	}
	var orderID, token any
	if d.OrderID != "" {
		orderID = d.OrderID
	}
	if d.FencingToken != 0 {
		token = d.FencingToken
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO stock_movements (sku, delta_available, delta_reserved, delta_sold, reason, order_id, fencing_token)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		sku, d.Available, d.Reserved, d.Sold, d.Reason, orderID, token); err != nil {
		return r, err
	}
	return r, EnqueueStockChanged(ctx, tx, r)
}

// EnqueueStockChanged writes a StockChanged event (key = sku) to the outbox.
func EnqueueStockChanged(ctx context.Context, tx pgx.Tx, r StockRow) error {
	return outbox.Enqueue(ctx, tx, events.TopicStockChanges, r.SKU, &eventsv1.StockChanged{
		Meta: events.NewMeta(producer), Sku: r.SKU,
		Available: r.Available, Reserved: r.Reserved, Sold: r.Sold,
		Version: r.Version, Warehouse: r.Warehouse,
	})
}

// EnqueueInventoryEvent writes an event about an order (key = order_id).
func EnqueueInventoryEvent(ctx context.Context, tx pgx.Tx, ev *eventsv1.InventoryEvent) error {
	ev.Meta = events.NewMeta(producer)
	return outbox.Enqueue(ctx, tx, events.TopicInventoryEvents, ev.OrderId, ev)
}

// ---------------------------------------------------------------- products

// Product is the product master record plus its stock.
type Product struct {
	SKU        string            `json:"sku"`
	Name       string            `json:"name"`
	Category   string            `json:"category"`
	PriceKZT   int64             `json:"priceKzt"`
	Attributes map[string]string `json:"attributes"`
	Version    int64             `json:"version"`
	Stock      *StockRow         `json:"stock,omitempty"`
	Shard      int               `json:"shard"`
}

// UpsertProduct inserts or updates a product and enqueues ProductUpserted.
func UpsertProduct(ctx context.Context, tx pgx.Tx, p *Product, warehouse string) error {
	err := tx.QueryRow(ctx, `
		INSERT INTO products (sku, name, category, price_kzt, attributes)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (sku) DO UPDATE SET name = EXCLUDED.name, category = EXCLUDED.category,
			price_kzt = EXCLUDED.price_kzt, attributes = EXCLUDED.attributes,
			version = products.version + 1, updated_at = now()
		RETURNING version`,
		p.SKU, p.Name, p.Category, p.PriceKZT, p.Attributes).Scan(&p.Version)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO stock (sku, warehouse) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		p.SKU, warehouse); err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, events.TopicProductCatalog, p.SKU, &eventsv1.ProductUpserted{
		Meta: events.NewMeta(producer), Sku: p.SKU, Name: p.Name, Category: p.Category,
		PriceKzt: p.PriceKZT, Attributes: p.Attributes, Version: p.Version,
	})
}

const productCols = `p.sku, p.name, p.category, p.price_kzt, p.attributes, p.version,
	s.warehouse, s.received, s.available, s.reserved, s.sold, s.version`

func scanProduct(row pgx.Row) (*Product, error) {
	p := &Product{Stock: &StockRow{}}
	err := row.Scan(&p.SKU, &p.Name, &p.Category, &p.PriceKZT, &p.Attributes, &p.Version,
		&p.Stock.Warehouse, &p.Stock.Received, &p.Stock.Available, &p.Stock.Reserved, &p.Stock.Sold, &p.Stock.Version)
	p.Stock.SKU = p.SKU
	return p, err
}

// GetProducts loads the given skus from one shard.
func GetProducts(ctx context.Context, q Querier, skus []string) ([]*Product, error) {
	rows, err := q.Query(ctx, `SELECT `+productCols+`
		FROM products p JOIN stock s USING (sku) WHERE p.sku = ANY($1)`, skus)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*Product, error) { return scanProduct(r) })
}

// SearchProducts filters by category and/or JSONB attributes (uses the GIN index).
func SearchProducts(ctx context.Context, q Querier, category string, attrs map[string]string, limit int) ([]*Product, error) {
	rows, err := q.Query(ctx, `SELECT `+productCols+`
		FROM products p JOIN stock s USING (sku)
		WHERE ($1 = '' OR p.category = $1) AND p.attributes @> $2
		ORDER BY p.sku LIMIT $3`, category, attrs, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (*Product, error) { return scanProduct(r) })
}

// Querier is satisfied by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}
