// Package api is the HTTP interface of payment-service.
package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5"

	"omnistock/pkg/httpx"
	"omnistock/services/payment-service/internal/ledger"
)

// New builds the router.
func New(l *ledger.Ledger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	mux.HandleFunc("GET /payments/{orderId}", func(w http.ResponseWriter, r *http.Request) {
		p, err := l.Payment(r.Context(), r.PathValue("orderId"))
		if errors.Is(err, pgx.ErrNoRows) {
			httpx.Error(w, http.StatusNotFound, "no payment for this order")
			return
		}
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, p)
	})
	mux.HandleFunc("GET /accounts/{id}", func(w http.ResponseWriter, r *http.Request) {
		a, err := l.Account(r.Context(), r.PathValue("id"))
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, a)
	})
	mux.HandleFunc("GET /ledger/audit", func(w http.ResponseWriter, r *http.Request) {
		a, err := l.Audit(r.Context())
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, a)
	})
	mux.HandleFunc("GET /admin/chaos", func(w http.ResponseWriter, r *http.Request) {
		httpx.JSON(w, http.StatusOK, l.Chaos())
	})
	mux.HandleFunc("POST /admin/chaos", func(w http.ResponseWriter, r *http.Request) {
		var c ledger.Chaos
		if err := httpx.Decode(r, &c); err != nil || c.FailRate < 0 || c.FailRate > 1 || c.DelayMs < 0 {
			httpx.Error(w, http.StatusBadRequest, "failRate in [0,1], delayMs >= 0")
			return
		}
		l.SetChaos(c)
		httpx.JSON(w, http.StatusOK, c)
	})
	// POST /admin/write-skew-demo?isolation=read_committed|serializable&parallel=20&balance=1000&amount=100
	mux.HandleFunc("POST /admin/write-skew-demo", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		res, err := l.WriteSkewDemo(r.Context(), q.Get("isolation"), num(q.Get("parallel"), 20),
			int64(num(q.Get("balance"), 1000)), int64(num(q.Get("amount"), 100)))
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, res)
	})
	return httpx.Recover(mux)
}

func num(s string, def int) int {
	if v, err := strconv.Atoi(s); err == nil && v > 0 {
		return v
	}
	return def
}
