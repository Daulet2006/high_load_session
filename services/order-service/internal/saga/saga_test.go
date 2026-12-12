package saga

import (
	"slices"
	"testing"
)

func TestHappyPath(t *testing.T) {
	d := Decide(Pending, EvStockReserved)
	if d.To != StockReserved || !slices.Equal(d.Actions, []Action{RequestPayment}) {
		t.Fatalf("reserve: %+v", d)
	}
	d = Decide(StockReserved, EvPaymentSucceeded)
	if d.To != Confirmed || !slices.Equal(d.Actions, []Action{PublishConfirmed}) {
		t.Fatalf("pay: %+v", d)
	}
}

func TestPaymentFailureCompensates(t *testing.T) {
	d := Decide(StockReserved, EvPaymentFailed)
	if d.To != Cancelled || !slices.Contains(d.Actions, PublishCancelled) {
		t.Fatalf("payment failure must release stock: %+v", d)
	}
}

func TestLatePaymentIsRefunded(t *testing.T) {
	d := Decide(Cancelled, EvPaymentSucceeded)
	if d.To != "" || !slices.Contains(d.Actions, RequestRefund) {
		t.Fatalf("late payment must be refunded: %+v", d)
	}
}

func TestDuplicatesAreIgnored(t *testing.T) {
	for _, c := range []struct {
		status string
		ev     Event
	}{
		{StockReserved, EvStockReserved},
		{Confirmed, EvPaymentSucceeded},
		{Confirmed, EvReservationExpired},
		{Cancelled, EvReservationFailed},
		{Cancelled, EvPaymentFailed},
	} {
		if d := Decide(c.status, c.ev); d.To != "" || len(d.Actions) != 0 {
			t.Errorf("%s + %s must be a no-op, got %+v", c.status, c.ev, d)
		}
	}
}

func TestConfirmedIsFinalExceptOversell(t *testing.T) {
	if d := Decide(Confirmed, EvPaymentFailed); d.To != "" {
		t.Fatal("confirmed order must not be cancelled by a stale payment failure")
	}
	d := Decide(Confirmed, EvCommitFailed)
	if d.To != Cancelled || !slices.Contains(d.Actions, RequestRefund) {
		t.Fatalf("oversell after expiry must refund: %+v", d)
	}
}
