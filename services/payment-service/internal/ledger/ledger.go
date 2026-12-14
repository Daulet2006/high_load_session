// Package ledger implements payments on a double-entry ledger with
// SERIALIZABLE transactions.
package ledger

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	eventsv1 "omnistock/gen/omnistock/events/v1"
	"omnistock/pkg/events"
	"omnistock/pkg/inbox"
	"omnistock/pkg/outbox"
	"omnistock/pkg/pgxx"
)

//go:embed schema.sql
var schemaSQL string

const producer = "payment-service"

// Chaos is the failure injection of the mock payment provider.
type Chaos struct {
	FailRate float64 `json:"failRate"` // 0..1 probability that the card is declined
	DelayMs  int     `json:"delayMs"`  // provider latency
}

// Ledger is the payment service.
type Ledger struct {
	pool           *pgxpool.Pool
	initialBalance int64
	mu             sync.RWMutex
	chaos          Chaos
	serialRetries  atomic.Int64
}

// New creates the ledger.
func New(pool *pgxpool.Pool, initialBalance int64, chaos Chaos) *Ledger {
	return &Ledger{pool: pool, initialBalance: initialBalance, chaos: chaos}
}

// Migrate applies the schema.
func (l *Ledger) Migrate(ctx context.Context) error {
	if _, err := l.pool.Exec(ctx, schemaSQL); err != nil {
		return err
	}
	if _, err := l.pool.Exec(ctx, outbox.Schema); err != nil {
		return err
	}
	_, err := l.pool.Exec(ctx, inbox.Schema)
	return err
}

// Chaos returns the current failure injection.
func (l *Ledger) Chaos() Chaos {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.chaos
}

// SetChaos changes the failure injection at runtime.
func (l *Ledger) SetChaos(c Chaos) {
	l.mu.Lock()
	l.chaos = c
	l.mu.Unlock()
	slog.Warn("chaos settings changed", "failRate", c.FailRate, "delayMs", c.DelayMs)
}

// SerializationRetries is the number of transactions PostgreSQL aborted with 40001.
func (l *Ledger) SerializationRetries() int64 { return l.serialRetries.Load() }

// balance reads SUM(amount) of an account inside tx.
func balance(ctx context.Context, tx pgx.Tx, account string) (int64, error) {
	var b int64
	err := tx.QueryRow(ctx, `SELECT COALESCE(SUM(amount_kzt), 0) FROM ledger_entries WHERE account_id = $1`, account).Scan(&b)
	return b, err
}

// post inserts a balanced ledger transaction: debit `from`, credit `to`.
func post(ctx context.Context, tx pgx.Tx, from, to string, amount int64, kind string, orderID any) error {
	txID := uuid.New()
	_, err := tx.Exec(ctx, `INSERT INTO ledger_entries (tx_id, account_id, amount_kzt, kind, order_id)
		VALUES ($1, $2, $3, $5, $6), ($1, $4, $7, $5, $6)`, txID, from, -amount, to, kind, orderID, amount)
	return err
}

// ensureCustomer opens a wallet with a starting balance the first time a customer pays.
func (l *Ledger) ensureCustomer(ctx context.Context, tx pgx.Tx, customer string) error {
	tag, err := tx.Exec(ctx, `INSERT INTO accounts (id, kind) VALUES ($1, 'CUSTOMER') ON CONFLICT DO NOTHING`, customer)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	return post(ctx, tx, "bank", customer, l.initialBalance, "TOPUP", nil)
}

// HandleCommand processes one PaymentCommand.
func (l *Ledger) HandleCommand(ctx context.Context, cmd *eventsv1.PaymentCommand, topic string) error {
	switch p := cmd.Payload.(type) {
	case *eventsv1.PaymentCommand_Request:
		return l.charge(ctx, cmd.GetMeta().GetEventId(), topic, cmd.OrderId, p.Request.Customer, p.Request.AmountKzt)
	case *eventsv1.PaymentCommand_Refund:
		return l.refund(ctx, cmd.GetMeta().GetEventId(), topic, cmd.OrderId)
	}
	return nil
}

// charge runs in a SERIALIZABLE transaction: "read balance, then insert a
// debit" is a check-then-act on a SUM over many rows. There is no single row
// to lock, so two concurrent payments of one customer could both see enough
// money (write skew). PostgreSQL's Serializable Snapshot Isolation detects the
// dangerous read/write dependency and aborts one transaction with 40001; we
// retry it and it then sees the new balance.
func (l *Ledger) charge(ctx context.Context, eventID, topic, orderID, customer string, amount int64) error {
	chaos := l.Chaos()
	if chaos.DelayMs > 0 { // slow provider; never hold a DB transaction open while waiting for it
		time.Sleep(time.Duration(chaos.DelayMs) * time.Millisecond)
	}
	declined := rand.Float64() < chaos.FailRate

	attempts, err := pgxx.Serializable(ctx, l.pool, func(tx pgx.Tx) error {
		first, err := inbox.FirstTime(ctx, tx, eventID, topic)
		if err != nil || !first {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM payments WHERE order_id = $1)`, orderID).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return nil // a different event asked to charge this order again: already done
		}
		if err := l.ensureCustomer(ctx, tx, customer); err != nil {
			return err
		}
		status, reason := "SUCCEEDED", ""
		if declined {
			status, reason = "FAILED", "CARD_DECLINED"
		} else {
			bal, err := balance(ctx, tx, customer)
			if err != nil {
				return err
			}
			if bal < amount {
				status, reason = "FAILED", "INSUFFICIENT_FUNDS"
			} else if err := post(ctx, tx, customer, "merchant", amount, "PAYMENT", orderID); err != nil {
				return err
			}
		}
		paymentID := uuid.NewString()
		if _, err := tx.Exec(ctx, `INSERT INTO payments (order_id, payment_id, customer, amount_kzt, status, reason)
			VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''))`, orderID, paymentID, customer, amount, status, reason); err != nil {
			return err
		}
		ev := &eventsv1.PaymentEvent{Meta: events.NewMeta(producer), OrderId: orderID}
		if status == "SUCCEEDED" {
			ev.Payload = &eventsv1.PaymentEvent_Succeeded{Succeeded: &eventsv1.PaymentSucceeded{PaymentId: paymentID, AmountKzt: amount}}
		} else {
			ev.Payload = &eventsv1.PaymentEvent_Failed{Failed: &eventsv1.PaymentFailed{Reason: reason}}
		}
		slog.Info("[PAYMENT] "+status, "orderId", orderID, "customer", customer, "amount", amount, "reason", reason)
		return outbox.Enqueue(ctx, tx, events.TopicPaymentEvents, orderID, ev)
	})
	if attempts > 1 {
		l.serialRetries.Add(int64(attempts - 1))
		slog.Info("serialization conflict resolved by retry", "orderId", orderID, "attempts", attempts)
	}
	return err
}

// refund reverses a successful payment (saga compensation).
func (l *Ledger) refund(ctx context.Context, eventID, topic, orderID string) error {
	_, err := pgxx.Serializable(ctx, l.pool, func(tx pgx.Tx) error {
		first, err := inbox.FirstTime(ctx, tx, eventID, topic)
		if err != nil || !first {
			return err
		}
		var customer, paymentID, status string
		var amount int64
		err = tx.QueryRow(ctx, `SELECT customer, payment_id::text, status, amount_kzt FROM payments
			WHERE order_id = $1 FOR UPDATE`, orderID).Scan(&customer, &paymentID, &status, &amount)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && status != "SUCCEEDED") {
			return nil // nothing to refund
		}
		if err != nil {
			return err
		}
		if err := post(ctx, tx, "merchant", customer, amount, "REFUND", orderID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE payments SET status = 'REFUNDED', updated_at = now() WHERE order_id = $1`, orderID); err != nil {
			return err
		}
		slog.Info("[PAYMENT] REFUNDED", "orderId", orderID, "amount", amount)
		return outbox.Enqueue(ctx, tx, events.TopicPaymentEvents, orderID, &eventsv1.PaymentEvent{
			Meta: events.NewMeta(producer), OrderId: orderID,
			Payload: &eventsv1.PaymentEvent_Refunded{Refunded: &eventsv1.PaymentRefunded{PaymentId: paymentID, AmountKzt: amount}},
		})
	})
	return err
}

// Account returns the balance and last entries of an account.
func (l *Ledger) Account(ctx context.Context, id string) (map[string]any, error) {
	var bal, n int64
	err := l.pool.QueryRow(ctx, `SELECT COALESCE(SUM(amount_kzt), 0), count(*) FROM ledger_entries WHERE account_id = $1`, id).Scan(&bal, &n)
	if err != nil {
		return nil, err
	}
	rows, err := l.pool.Query(ctx, `SELECT tx_id::text, amount_kzt, kind, COALESCE(order_id::text, ''), created_at
		FROM ledger_entries WHERE account_id = $1 ORDER BY id DESC LIMIT 20`, id)
	if err != nil {
		return nil, err
	}
	entries, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (map[string]any, error) {
		var tx, kind, order string
		var amt int64
		var at time.Time
		err := r.Scan(&tx, &amt, &kind, &order, &at)
		return map[string]any{"txId": tx, "amountKzt": amt, "kind": kind, "orderId": order, "at": at}, err
	})
	return map[string]any{"account": id, "balanceKzt": bal, "entries": n, "last": entries}, err
}

// Payment returns the payment of an order.
func (l *Ledger) Payment(ctx context.Context, orderID string) (map[string]any, error) {
	var pid, customer, status string
	var reason *string
	var amount int64
	err := l.pool.QueryRow(ctx, `SELECT payment_id::text, customer, status, reason, amount_kzt FROM payments WHERE order_id = $1`,
		orderID).Scan(&pid, &customer, &status, &reason, &amount)
	if err != nil {
		return nil, err
	}
	return map[string]any{"orderId": orderID, "paymentId": pid, "customer": customer, "status": status,
		"reason": reason, "amountKzt": amount}, nil
}

// Audit verifies the global invariants of the ledger.
func (l *Ledger) Audit(ctx context.Context) (map[string]any, error) {
	var total, unbalanced, entries int64
	var byStatus string
	err := l.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(amount_kzt), 0), count(*),
		       (SELECT count(*) FROM (SELECT tx_id FROM ledger_entries GROUP BY tx_id HAVING SUM(amount_kzt) <> 0) u),
		       (SELECT COALESCE(json_object_agg(status, n)::text, '{}') FROM (SELECT status, count(*) n FROM payments GROUP BY status) s)
		FROM ledger_entries`).Scan(&total, &entries, &unbalanced, &byStatus)
	if err != nil {
		return nil, err
	}
	var negative int64
	_ = l.pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT account_id FROM ledger_entries e JOIN accounts a ON a.id = e.account_id
		WHERE a.kind = 'CUSTOMER' AND a.id NOT LIKE 'demo-%' GROUP BY account_id HAVING SUM(amount_kzt) < 0) x`).Scan(&negative)
	return map[string]any{
		"sumOfAllEntries": total, "entries": entries, "unbalancedTransactions": unbalanced,
		"customersWithNegativeBalance": negative, "payments": json.RawMessage(byStatus),
		"note":                 "demo-* wallets of the write-skew demo are excluded",
		"serializationRetries": l.SerializationRetries(),
		"invariantsOk":         total == 0 && unbalanced == 0 && negative == 0,
	}, nil
}

// WriteSkewDemo opens a wallet with `balance` and fires `parallel` concurrent
// withdrawals of `amount`, each doing "read SUM(balance) -> check -> insert".
// With READ COMMITTED several see the same old balance and all succeed: the
// balance goes negative (write skew). With SERIALIZABLE, PostgreSQL aborts the
// conflicting ones (40001), they retry, and the balance never goes below 0.
func (l *Ledger) WriteSkewDemo(ctx context.Context, isolation string, parallel int, balanceKZT, amount int64) (map[string]any, error) {
	iso := pgx.ReadCommitted
	if isolation == "serializable" {
		iso = pgx.Serializable
	} else {
		isolation = "read_committed"
	}
	account := "demo-" + uuid.NewString()[:8]
	if err := pgxx.InTx(ctx, l.pool, pgx.ReadCommitted, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO accounts (id, kind) VALUES ($1, 'CUSTOMER')`, account); err != nil {
			return err
		}
		return post(ctx, tx, "bank", account, balanceKZT, "TOPUP", nil)
	}); err != nil {
		return nil, err
	}

	var ok, rejected, retries atomic.Int64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for attempt := 1; attempt <= 50; attempt++ {
				withdrew := false
				err := pgxx.InTx(ctx, l.pool, iso, func(tx pgx.Tx) error {
					bal, err := balance(ctx, tx, account)
					if err != nil {
						return err
					}
					time.Sleep(10 * time.Millisecond) // widen the race window
					if bal < amount {
						return nil
					}
					withdrew = true
					return post(ctx, tx, account, "merchant", amount, "DEMO", nil)
				})
				if pgxx.IsSerializationFailure(err) {
					retries.Add(1)
					time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
					continue
				}
				if err == nil && withdrew {
					ok.Add(1)
				} else {
					rejected.Add(1)
				}
				return
			}
		}()
	}
	close(start)
	wg.Wait()

	var final int64
	_ = l.pool.QueryRow(ctx, `SELECT COALESCE(SUM(amount_kzt), 0) FROM ledger_entries WHERE account_id = $1`, account).Scan(&final)
	expected := balanceKZT / amount
	return map[string]any{
		"isolation": isolation, "account": account, "startBalance": balanceKZT, "withdrawal": amount,
		"parallel": parallel, "succeeded": ok.Load(), "rejected": rejected.Load(),
		"serializationRetries": retries.Load(), "maxPossible": expected, "finalBalance": final,
		"anomaly":     final < 0,
		"explanation": fmt.Sprintf("at most %d withdrawals can succeed; finalBalance < 0 means write skew", expected),
	}, nil
}
