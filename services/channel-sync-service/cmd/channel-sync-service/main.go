// Command channel-sync-service connects OmniStock with external sales
// channels: it pushes stock levels out and turns marketplace webhooks into
// orders (exactly once, thanks to the Idempotency-Key).
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"omnistock/pkg/envx"
	"omnistock/pkg/events"
	"omnistock/pkg/httpx"
	"omnistock/pkg/kafkax"
	"omnistock/pkg/logx"
	"omnistock/pkg/retry"
	syncer "omnistock/services/channel-sync-service/internal/sync"
)

func main() {
	logx.Setup("channel-sync-service")
	if err := run(); err != nil {
		slog.Error("channel-sync-service stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	brokers := envx.List("KAFKA_BROKERS", "localhost:29092")
	writer := kafkax.NewWriter(brokers)
	defer writer.Close()
	s := syncer.New(envx.String("MARKETPLACE_URL", "http://localhost:8087"), envx.List("CHANNELS", "kaspi,site"), writer, brokers)
	orderURL := envx.String("ORDER_SERVICE_URL", "http://localhost:8081")

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	mux.HandleFunc("GET /admin/breakers", func(w http.ResponseWriter, r *http.Request) {
		httpx.JSON(w, http.StatusOK, s.Breakers())
	})
	mux.HandleFunc("POST /admin/dlq/replay", func(w http.ResponseWriter, r *http.Request) {
		res, err := s.ReplayDLQ(r.Context())
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, res)
	})
	mux.HandleFunc("POST /webhooks/kaspi/orders", kaspiWebhook(orderURL))

	g, gctx := errgroup.WithContext(ctx)
	srv := httpx.Server(envx.String("HTTP_ADDR", ":8080"), httpx.Recover(mux))
	g.Go(func() error {
		slog.Info("http listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(sctx)
	})
	g.Go(func() error {
		return kafkax.RunGroup(gctx, kafkax.ConsumerConfig{Brokers: brokers, GroupID: "channel-sync-service",
			Topics: []string{events.TopicStockChanges}, Workers: envx.Int("CONSUMER_WORKERS", 3)}, s.HandleStockChanged)
	})
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// kaspiWebhook converts a Kaspi order notification into an order. Kaspi
// re-sends a webhook until it gets 200, so the same order can arrive many
// times: the Kaspi order code becomes the Idempotency-Key, and order-service
// creates the order exactly once. Because the call is idempotent we can also
// safely retry it ourselves on timeouts/5xx.
func kaspiWebhook(orderURL string) http.HandlerFunc {
	client := &http.Client{Timeout: 3 * time.Second}
	return func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			OrderCode string `json:"orderCode"`
			Customer  string `json:"customer"`
			Items     []struct {
				SKU string `json:"sku"`
				Qty int32  `json:"qty"`
			} `json:"items"`
		}
		if err := httpx.Decode(r, &in); err != nil || in.OrderCode == "" {
			httpx.Error(w, http.StatusBadRequest, "orderCode, customer, items required")
			return
		}
		body, _ := json.Marshal(map[string]any{"channel": "KASPI", "customer": in.Customer, "items": in.Items})
		var status int
		var respBody []byte
		var replayed string
		policy := retry.Policy{Attempts: 4, Base: 200 * time.Millisecond, Max: 2 * time.Second}
		err := retry.Do(r.Context(), policy, func(int) error {
			req, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, orderURL+"/orders", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "kaspi-"+in.OrderCode)
			resp, err := client.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			status = resp.StatusCode
			replayed = resp.Header.Get("Idempotent-Replayed")
			respBody, _ = io.ReadAll(resp.Body)
			if status >= 500 {
				return fmt.Errorf("order-service answered %d", status)
			}
			return nil
		})
		if err != nil {
			httpx.Error(w, http.StatusBadGateway, err.Error())
			return
		}
		slog.Info("kaspi webhook processed", "orderCode", in.OrderCode, "orderServiceStatus", status)
		w.Header().Set("Content-Type", "application/json")
		if replayed != "" {
			w.Header().Set("Idempotent-Replayed", replayed)
		}
		w.WriteHeader(status)
		_, _ = w.Write(respBody)
	}
}
