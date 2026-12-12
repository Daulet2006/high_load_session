// Package api is the REST/JSON interface of order-service.
package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"omnistock/pkg/httpx"
	"omnistock/services/order-service/internal/service"
	"omnistock/services/order-service/internal/store"
)

type handler struct{ svc *service.Service }

// New builds the router.
func New(svc *service.Service) http.Handler {
	h := &handler{svc}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	mux.HandleFunc("POST /orders", h.create)
	mux.HandleFunc("GET /orders", h.list)
	mux.HandleFunc("GET /orders/stats", h.stats)
	mux.HandleFunc("GET /orders/{id}", h.get)
	mux.HandleFunc("GET /orders/{id}/history", h.history)
	mux.HandleFunc("GET /admin/replication", h.replication)
	return httpx.Recover(mux)
}

func (h *handler) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, service.ErrValidation):
		httpx.Error(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, service.ErrOutOfStock):
		httpx.Error(w, http.StatusConflict, err.Error())
	case errors.Is(err, service.ErrIdempotencyMismatch):
		httpx.Error(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, store.ErrNotFound):
		httpx.Error(w, http.StatusNotFound, err.Error())
	case strings.Contains(err.Error(), "inventory unavailable"):
		httpx.Error(w, http.StatusServiceUnavailable, err.Error())
	default:
		httpx.Error(w, http.StatusInternalServerError, err.Error())
	}
}

// create: POST /orders with header Idempotency-Key.
func (h *handler) create(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 200 {
		httpx.Error(w, http.StatusBadRequest, "Idempotency-Key header is required")
		return
	}
	var req service.CreateRequest
	if err := httpx.Decode(r, &req); err != nil {
		httpx.Error(w, http.StatusBadRequest, err.Error())
		return
	}
	res, err := h.svc.CreateOrder(r.Context(), key, req)
	if err != nil {
		h.fail(w, err)
		return
	}
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		httpx.JSON(w, http.StatusOK, res.Order)
		return
	}
	w.Header().Set("X-Write-LSN", res.WriteLSN)
	w.Header().Set("Location", "/orders/"+res.Order.ID)
	httpx.JSON(w, http.StatusCreated, map[string]any{"order": res.Order, "writeLsn": res.WriteLSN})
}

// get: GET /orders/{id}?consistency=eventual|ryw|strong&minLsn=0/3000060
func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	consistency := q.Get("consistency")
	if consistency == "" {
		consistency = service.ReadYourWrites
	}
	minLSN := q.Get("minLsn")
	if minLSN == "" {
		minLSN = r.Header.Get("X-Min-LSN")
	}
	res, err := h.svc.GetOrder(r.Context(), r.PathValue("id"), consistency, minLSN)
	if res != nil {
		w.Header().Set("X-Served-By", res.ServedBy)
	}
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"servedBy": res.ServedBy, "consistency": consistency, "order": res.Order})
}

// list: GET /orders?status=&customer=&channel=&limit=&cursor=<createdAt>|<id>
func (h *handler) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.ListFilter{Status: q.Get("status"), Customer: q.Get("customer"),
		Channel: strings.ToUpper(q.Get("channel")), Limit: 20}
	if n, err := strconv.Atoi(q.Get("limit")); err == nil && n > 0 && n <= 200 {
		f.Limit = n
	}
	if c := q.Get("cursor"); c != "" {
		ts, id, ok := strings.Cut(c, "|")
		t, err := time.Parse(time.RFC3339Nano, ts)
		if !ok || err != nil {
			httpx.Error(w, http.StatusBadRequest, "bad cursor")
			return
		}
		f.AfterCreated, f.AfterID = &t, id
	}
	orders, err := h.svc.ListOrders(r.Context(), f)
	if err != nil {
		h.fail(w, err)
		return
	}
	out := map[string]any{"servedBy": "replica", "items": orders}
	if len(orders) == f.Limit {
		last := orders[len(orders)-1]
		out["nextCursor"] = last.CreatedAt.Format(time.RFC3339Nano) + "|" + last.ID
	}
	httpx.JSON(w, http.StatusOK, out)
}

func (h *handler) history(w http.ResponseWriter, r *http.Request) {
	hist, err := h.svc.History(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"orderId": r.PathValue("id"), "history": hist})
}

func (h *handler) stats(w http.ResponseWriter, r *http.Request) {
	s, err := h.svc.Stats(r.Context())
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"servedBy": "replica", "rows": s})
}

func (h *handler) replication(w http.ResponseWriter, r *http.Request) {
	httpx.JSON(w, http.StatusOK, h.svc.Replication(r.Context()))
}
