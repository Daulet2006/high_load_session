// Command marketplace-mock emulates external sales channels (Kaspi, the web
// shop). It stores the stock level we push, can simulate an outage, and can
// send duplicate order webhooks.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"omnistock/pkg/envx"
	"omnistock/pkg/httpx"
	"omnistock/pkg/logx"
)

type offer struct {
	Available int32     `json:"available"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type market struct {
	mu     sync.Mutex
	offers map[string]map[string]offer // channel -> sku -> offer
	down   map[string]bool
	stale  int
}

func main() {
	logx.Setup("marketplace-mock")
	m := &market{offers: map[string]map[string]offer{}, down: map[string]bool{}}
	webhookURL := envx.String("WEBHOOK_URL", "http://localhost:8086/webhooks/kaspi/orders")

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	mux.HandleFunc("PUT /channels/{ch}/offers/{sku}", func(w http.ResponseWriter, r *http.Request) {
		ch, sku := r.PathValue("ch"), r.PathValue("sku")
		var in offer
		if err := httpx.Decode(r, &in); err != nil {
			httpx.Error(w, http.StatusBadRequest, err.Error())
			return
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.down[ch] {
			httpx.Error(w, http.StatusServiceUnavailable, ch+" is down (simulated outage)")
			return
		}
		if m.offers[ch] == nil {
			m.offers[ch] = map[string]offer{}
		}
		if cur, ok := m.offers[ch][sku]; ok && cur.Version >= in.Version {
			m.stale++ // duplicate or out-of-order update: keep the newer one
			httpx.JSON(w, http.StatusOK, map[string]any{"status": "ignored-stale", "current": cur})
			return
		}
		in.UpdatedAt = time.Now().UTC()
		m.offers[ch][sku] = in
		httpx.JSON(w, http.StatusOK, map[string]any{"status": "updated", "offer": in})
	})
	mux.HandleFunc("GET /channels/{ch}/offers", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		httpx.JSON(w, http.StatusOK, map[string]any{"channel": r.PathValue("ch"), "down": m.down[r.PathValue("ch")],
			"staleUpdatesIgnored": m.stale, "offers": m.offers[r.PathValue("ch")]})
	})
	// POST /admin/outage {"channel":"kaspi","down":true}
	mux.HandleFunc("POST /admin/outage", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Channel string `json:"channel"`
			Down    bool   `json:"down"`
		}
		if err := httpx.Decode(r, &in); err != nil || in.Channel == "" {
			httpx.Error(w, http.StatusBadRequest, "channel and down required")
			return
		}
		m.mu.Lock()
		m.down[in.Channel] = in.Down
		m.mu.Unlock()
		slog.Warn("outage switched", "channel", in.Channel, "down", in.Down)
		httpx.JSON(w, http.StatusOK, in)
	})
	// POST /simulate/kaspi-order {"customer":"...","items":[...],"duplicates":3}
	// Sends the SAME webhook several times in parallel, like a marketplace
	// that retries because it did not get our 200 in time.
	mux.HandleFunc("POST /simulate/kaspi-order", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Customer   string            `json:"customer"`
			Items      []json.RawMessage `json:"items"`
			Duplicates int               `json:"duplicates"`
		}
		if err := httpx.Decode(r, &in); err != nil {
			httpx.Error(w, http.StatusBadRequest, err.Error())
			return
		}
		if in.Duplicates <= 0 {
			in.Duplicates = 3
		}
		code := fmt.Sprintf("KSP-%d", time.Now().UnixNano()%1_000_000_000)
		body, _ := json.Marshal(map[string]any{"orderCode": code, "customer": in.Customer, "items": in.Items})
		results := make([]map[string]any, in.Duplicates)
		var wg sync.WaitGroup
		for i := range in.Duplicates {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := http.Post(webhookURL, "application/json", bytes.NewReader(body))
				if err != nil {
					results[i] = map[string]any{"error": err.Error()}
					return
				}
				defer resp.Body.Close()
				var payload map[string]any
				b, _ := io.ReadAll(resp.Body)
				_ = json.Unmarshal(b, &payload)
				orderID := ""
				if o, ok := payload["order"].(map[string]any); ok {
					orderID, _ = o["id"].(string)
				} else if id, ok := payload["id"].(string); ok {
					orderID = id
				}
				results[i] = map[string]any{"status": resp.StatusCode, "replayed": resp.Header.Get("Idempotent-Replayed") == "true",
					"orderId": orderID, "error": payload["error"]}
			}()
		}
		wg.Wait()
		httpx.JSON(w, http.StatusOK, map[string]any{"orderCode": code, "webhooksSent": in.Duplicates, "responses": results})
	})

	srv := httpx.Server(envx.String("HTTP_ADDR", ":8080"), httpx.Recover(mux))
	slog.Info("http listening", "addr", srv.Addr)
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("stopped", "err", err)
		os.Exit(1)
	}
}
