// Package api exposes inventory-service over HTTP (JSON) and gRPC (protobuf).
package api

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/jackc/pgx/v5"

	"omnistock/pkg/election"
	"omnistock/pkg/httpx"
	"omnistock/services/inventory-service/internal/shard"
	"omnistock/services/inventory-service/internal/service"
	"omnistock/services/inventory-service/internal/store"
)

// HTTP holds the handlers.
type HTTP struct {
	svc     *service.Service
	elector *election.Elector
	stall   *atomic.Int64 // seconds of simulated pause requested for the expirer
}

// NewHTTP builds the router.
func NewHTTP(svc *service.Service, el *election.Elector, stall *atomic.Int64) http.Handler {
	h := &HTTP{svc: svc, elector: el, stall: stall}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	mux.HandleFunc("POST /products", h.createProduct)
	mux.HandleFunc("GET /products", h.searchProducts)
	mux.HandleFunc("GET /products/{sku}", h.getProduct)
	mux.HandleFunc("POST /products/{sku}/restock", h.restock)
	mux.HandleFunc("GET /products/{sku}/movements", h.movements)
	mux.HandleFunc("POST /pos/sales", h.sell)
	mux.HandleFunc("GET /pos/audit/{sku}", h.audit)
	mux.HandleFunc("GET /admin/shards", h.shards)
	mux.HandleFunc("GET /admin/leader", h.leader)
	mux.HandleFunc("POST /admin/expirer/stall", h.stallExpirer)
	mux.HandleFunc("GET /admin/explain/{name}", h.explain)
	return httpx.Recover(mux)
}

func (h *HTTP) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		httpx.Error(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrInsufficient):
		httpx.Error(w, http.StatusConflict, err.Error())
	case errors.Is(err, service.ErrBadMode):
		httpx.Error(w, http.StatusBadRequest, err.Error())
	default:
		httpx.Error(w, http.StatusInternalServerError, err.Error())
	}
}

type createProductReq struct {
	SKU          string            `json:"sku"`
	Name         string            `json:"name"`
	Category     string            `json:"category"`
	PriceKZT     int64             `json:"priceKzt"`
	Attributes   map[string]string `json:"attributes"`
	InitialStock int32             `json:"initialStock"`
}

func (h *HTTP) createProduct(w http.ResponseWriter, r *http.Request) {
	var req createProductReq
	if err := httpx.Decode(r, &req); err != nil {
		httpx.Error(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.SKU == "" || req.Name == "" || req.Category == "" || req.PriceKZT <= 0 || req.InitialStock < 0 {
		httpx.Error(w, http.StatusBadRequest, "sku, name, category, priceKzt>0 required; initialStock>=0")
		return
	}
	p := &store.Product{SKU: req.SKU, Name: req.Name, Category: req.Category, PriceKZT: req.PriceKZT, Attributes: req.Attributes}
	if err := h.svc.CreateProduct(r.Context(), p, req.InitialStock); err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusCreated, p)
}

func (h *HTTP) getProduct(w http.ResponseWriter, r *http.Request) {
	ps, err := h.svc.GetProducts(r.Context(), []string{r.PathValue("sku")})
	if err != nil {
		h.fail(w, err)
		return
	}
	if len(ps) == 0 {
		h.fail(w, store.ErrNotFound)
		return
	}
	httpx.JSON(w, http.StatusOK, ps[0])
}

// searchProducts: GET /products?category=phones&attr=color:black,memory:256GB
func (h *HTTP) searchProducts(w http.ResponseWriter, r *http.Request) {
	attrs := map[string]string{}
	for _, kv := range strings.Split(r.URL.Query().Get("attr"), ",") {
		if k, v, ok := strings.Cut(kv, ":"); ok {
			attrs[k] = v
		}
	}
	limit := atoi(r.URL.Query().Get("limit"), 50)
	ps, err := h.svc.SearchProducts(r.Context(), r.URL.Query().Get("category"), attrs, limit)
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"scatterGather": len(h.svc.Shards()), "items": ps})
}

func (h *HTTP) restock(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Qty int32 `json:"qty"`
	}
	if err := httpx.Decode(r, &req); err != nil || req.Qty <= 0 {
		httpx.Error(w, http.StatusBadRequest, "qty > 0 required")
		return
	}
	row, err := h.svc.Restock(r.Context(), r.PathValue("sku"), req.Qty)
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, row)
}

func (h *HTTP) movements(w http.ResponseWriter, r *http.Request) {
	sku := r.PathValue("sku")
	sh := h.svc.Shards()[h.svc.Router().ShardOf(sku)]
	rows, err := sh.Pool.Query(r.Context(), `
		SELECT tableoid::regclass::text, delta_available, delta_reserved, delta_sold, reason,
		       COALESCE(order_id::text, ''), COALESCE(fencing_token, 0), created_at
		FROM stock_movements WHERE sku = $1 ORDER BY created_at DESC LIMIT $2`, sku, atoi(r.URL.Query().Get("limit"), 50))
	if err != nil {
		h.fail(w, err)
		return
	}
	type mv struct {
		Partition string `json:"partition"`
		DAvail    int    `json:"deltaAvailable"`
		DRes      int    `json:"deltaReserved"`
		DSold     int    `json:"deltaSold"`
		Reason    string `json:"reason"`
		OrderID   string `json:"orderId,omitempty"`
		Token     int64  `json:"fencingToken,omitempty"`
		At        string `json:"at"`
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (mv, error) {
		var m mv
		var at any
		err := row.Scan(&m.Partition, &m.DAvail, &m.DRes, &m.DSold, &m.Reason, &m.OrderID, &m.Token, &at)
		m.At = fmt.Sprint(at)
		return m, err
	})
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"sku": sku, "shard": sh.ID, "movements": out})
}

func (h *HTTP) sell(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SKU  string `json:"sku"`
		Qty  int32  `json:"qty"`
		Mode string `json:"mode"`
	}
	if err := httpx.Decode(r, &req); err != nil || req.SKU == "" || req.Qty <= 0 {
		httpx.Error(w, http.StatusBadRequest, "sku and qty > 0 required")
		return
	}
	if req.Mode == "" {
		req.Mode = service.ModeAtomic
	}
	res, err := h.svc.Sell(r.Context(), req.SKU, req.Qty, req.Mode)
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, res)
}

func (h *HTTP) audit(w http.ResponseWriter, r *http.Request) {
	a, err := h.svc.Audit(r.Context(), r.PathValue("sku"))
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, a)
}

func (h *HTTP) shards(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"buckets": shard.Buckets, "bucketToShard": h.svc.Router().BucketMap()}
	if sku := r.URL.Query().Get("sku"); sku != "" {
		out["sku"] = sku
		out["bucket"] = shard.Bucket(sku)
		out["shard"] = h.svc.Router().ShardOf(sku)
	}
	var counts []map[string]any
	for _, sh := range h.svc.Shards() {
		var products, reservations int64
		_ = sh.Pool.QueryRow(r.Context(), `SELECT (SELECT count(*) FROM products), (SELECT count(*) FROM reservations)`).
			Scan(&products, &reservations)
		counts = append(counts, map[string]any{"shard": sh.ID, "name": sh.Name, "products": products, "reservations": reservations})
	}
	out["shards"] = counts
	httpx.JSON(w, http.StatusOK, out)
}

func (h *HTTP) leader(w http.ResponseWriter, r *http.Request) {
	httpx.JSON(w, http.StatusOK, map[string]any{
		"election": h.elector.Status(r.Context()),
		"fence":    h.svc.FenceStatus(r.Context()),
	})
}

// stallExpirer simulates a stop-the-world pause (long GC, VM freeze) of the
// leader: it stops renewing its etcd lease and sleeps, then tries to write.
func (h *HTTP) stallExpirer(w http.ResponseWriter, r *http.Request) {
	sec := atoi(r.URL.Query().Get("seconds"), 15)
	h.stall.Store(int64(sec))
	httpx.JSON(w, http.StatusAccepted, map[string]any{"stallSeconds": sec,
		"note": "if this instance is the leader, it will freeze, lose its lease, then be fenced"})
}

// explain runs EXPLAIN ANALYZE for the main queries, to show index usage.
var explainQueries = map[string]string{
	"expiry":     `SELECT order_id, sku FROM reservations WHERE status = 'ACTIVE' AND expires_at < now() ORDER BY expires_at LIMIT 200`,
	"attributes": `SELECT sku FROM products WHERE attributes @> '{"color":"black"}'`,
	"category":   `SELECT sku FROM products WHERE category = 'phones'`,
	"movements":  `SELECT * FROM stock_movements WHERE created_at >= date_trunc('month', now()) AND sku = 'IPHONE-15'`,
	"by-sku":     `SELECT * FROM stock WHERE sku = 'IPHONE-15'`,
}

func (h *HTTP) explain(w http.ResponseWriter, r *http.Request) {
	q, ok := explainQueries[r.PathValue("name")]
	if !ok {
		keys := make([]string, 0, len(explainQueries))
		for k := range explainQueries {
			keys = append(keys, k)
		}
		httpx.Error(w, http.StatusNotFound, "known: "+strings.Join(keys, ", "))
		return
	}
	sh := h.svc.Shards()[atoi(r.URL.Query().Get("shard"), 0)%len(h.svc.Shards())]
	var plan []string
	err := pgx.BeginFunc(r.Context(), sh.Pool, func(tx pgx.Tx) error {
		if r.URL.Query().Get("noseqscan") == "1" {
			// tiny demo tables fit in one page, so the planner rightly prefers a seq scan;
			// this shows which index it WOULD use at scale
			if _, err := tx.Exec(r.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
				return err
			}
		}
		rows, err := tx.Query(r.Context(), "EXPLAIN (ANALYZE, BUFFERS) "+q)
		if err != nil {
			return err
		}
		plan, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil {
		h.fail(w, err)
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"shard": sh.ID, "query": q, "plan": plan})
}

func atoi(s string, def int) int {
	if v, err := strconv.Atoi(s); err == nil && v > 0 {
		return v
	}
	return def
}

