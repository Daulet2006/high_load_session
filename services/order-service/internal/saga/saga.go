// Package saga is the order saga as a pure state machine (no I/O), so every
// transition can be unit-tested and explained on one screen.
//
// A saga replaces a distributed ACID transaction (2PC) across services: each
// step is a local transaction in one service, and a failure triggers
// compensating steps that semantically undo the earlier ones.
//
//	PENDING --StockReserved--> STOCK_RESERVED --PaymentSucceeded--> CONFIRMED
//	   |                           |    |                               |
//	   | ReservationFailed         |    | PaymentFailed / Expired       | CommitFailed
//	   v                           v    v                               v
//	CANCELLED <--------------------+----+------------- CANCELLED + refund
//
// order-service is the orchestrator: it reacts to events and sends commands.
package saga

// Order statuses.
const (
	Pending       = "PENDING"
	StockReserved = "STOCK_RESERVED"
	Confirmed     = "CONFIRMED"
	Cancelled     = "CANCELLED"
)

// Event is what happened in another service.
type Event int

const (
	EvStockReserved Event = iota + 1
	EvReservationFailed
	EvReservationExpired
	EvCommitFailed
	EvPaymentSucceeded
	EvPaymentFailed
	EvPaymentRefunded
)

func (e Event) String() string {
	return [...]string{"?", "StockReserved", "ReservationFailed", "ReservationExpired",
		"CommitFailed", "PaymentSucceeded", "PaymentFailed", "PaymentRefunded"}[e]
}

// Action is a command/event the orchestrator must publish (via the outbox).
type Action int

const (
	RequestPayment   Action = iota + 1 // -> payment.commands
	RequestRefund                      // -> payment.commands (compensation of a payment)
	PublishConfirmed                   // -> order.events (inventory: held -> sold)
	PublishCancelled                   // -> order.events (inventory: release stock = compensation)
)

// Decision is the result of applying an event to the current status.
type Decision struct {
	To      string // new status; "" = unchanged
	Reason  string // cancel reason
	Refund  string // new refund status: REQUESTED / REFUNDED / ""
	Actions []Action
}

// Decide is the transition function. Unknown or late combinations return an
// empty Decision: duplicates and reordered events are ignored safely.
func Decide(status string, ev Event) Decision {
	switch {
	case status == Pending && ev == EvStockReserved:
		return Decision{To: StockReserved, Actions: []Action{RequestPayment}}

	case status == Pending && ev == EvReservationFailed:
		// inventory already compensated its own partial holds
		return Decision{To: Cancelled, Reason: "OUT_OF_STOCK"}

	case (status == Pending || status == StockReserved) && ev == EvReservationExpired:
		return Decision{To: Cancelled, Reason: "RESERVATION_EXPIRED", Actions: []Action{PublishCancelled}}

	case status == StockReserved && ev == EvPaymentSucceeded:
		return Decision{To: Confirmed, Actions: []Action{PublishConfirmed}}

	case status == StockReserved && ev == EvPaymentFailed:
		return Decision{To: Cancelled, Reason: "PAYMENT_FAILED", Actions: []Action{PublishCancelled}}

	case status == Cancelled && ev == EvPaymentSucceeded:
		// money arrived after the hold expired: give it back
		return Decision{Refund: "REQUESTED", Actions: []Action{RequestRefund}}

	case status == Cancelled && ev == EvStockReserved:
		// a hold created for an order that is already cancelled: release it
		return Decision{Actions: []Action{PublishCancelled}}

	case status == Confirmed && ev == EvCommitFailed:
		// paid, but the hold had expired and the stock was sold meanwhile
		return Decision{To: Cancelled, Reason: "SOLD_OUT_AFTER_HOLD_EXPIRED", Refund: "REQUESTED",
			Actions: []Action{RequestRefund, PublishCancelled}}

	case ev == EvPaymentRefunded:
		return Decision{Refund: "REFUNDED"}
	}
	return Decision{}
}
