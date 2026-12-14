// Command console serves the OmniStock web console: a live view of the Kafka
// events between the services, an interactive API reference (OpenAPI) and
// the state of the cluster (brokers, leaders, replicas, breakers, stock).
//
// The browser talks only to the console: /svc/{service}/... is proxied to the
// service, so the page works without CORS and without knowing internal hosts.
package main

import (
	"context"
	"encoding/json"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"omnistock/pkg/envx"
	"omnistock/pkg/httpx"
	"omnistock/pkg/logx"
	"omnistock/services/console/internal/live"
	"omnistock/services/console/web"
)

// services the console can reach; the names are used in /svc/{name}/.
var services = []struct{ name, env, def string }{
	{"order", "ORDER_URL", "http://localhost:8081"},
	{"inventory-1", "INVENTORY_1_URL", "http://localhost:8082"},
	{"inventory-2", "INVENTORY_2_URL", "http://localhost:8083"},
	{"payment", "PAYMENT_URL", "http://localhost:8084"},
	{"catalog", "CATALOG_URL", "http://localhost:8085"},
	{"channel-sync", "CHANNEL_SYNC_URL", "http://localhost:8086"},
	{"marketplace", "MARKETPLACE_URL", "http://localhost:8087"},
}

func main() {
	logx.Setup("console")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	brokers := envx.List("KAFKA_BROKERS", "localhost:29092,localhost:29093,localhost:29094")
	hub := live.NewHub(envx.Int("KEEP_EVENTS", 400))
	go live.Tail(ctx, brokers, hub)

	targets := map[string]*url.URL{}
	mux := http.NewServeMux()
	for _, s := range services {
		u, err := url.Parse(envx.String(s.env, s.def))
		if err != nil {
			slog.Error("bad service url", "service", s.name, "err", err)
			os.Exit(1)
		}
		targets[s.name] = u
		p := httputil.NewSingleHostReverseProxy(u)
		p.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": s.name + " is unreachable: " + err.Error()})
		}
		mux.Handle("/svc/"+s.name+"/", http.StripPrefix("/svc/"+s.name, p))
	}

	static, _ := fs.Sub(web.FS, "static")
	mux.Handle("/", http.FileServerFS(static))
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	mux.HandleFunc("GET /api/events", hub.ServeSSE)
	mux.HandleFunc("GET /api/kafka", live.KafkaStatus(brokers))
	mux.HandleFunc("GET /api/health", health(targets))

	// No WriteTimeout: the event stream is a long-lived response.
	srv := &http.Server{Addr: envx.String("HTTP_ADDR", ":8090"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	slog.Info("console listening", "addr", srv.Addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("stopped", "err", err)
		os.Exit(1)
	}
}

// health checks /healthz of every service in parallel.
func health(targets map[string]*url.URL) http.HandlerFunc {
	client := &http.Client{Timeout: 1500 * time.Millisecond}
	return func(w http.ResponseWriter, r *http.Request) {
		var mu sync.Mutex
		var wg sync.WaitGroup
		out := map[string]map[string]any{}
		for name, u := range targets {
			wg.Add(1)
			go func() {
				defer wg.Done()
				start := time.Now()
				req, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, u.String()+"/healthz", nil)
				resp, err := client.Do(req)
				up := err == nil && resp.StatusCode == http.StatusOK
				if resp != nil {
					resp.Body.Close()
				}
				mu.Lock()
				out[name] = map[string]any{"up": up, "ms": time.Since(start).Milliseconds()}
				mu.Unlock()
			}()
		}
		wg.Wait()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}
}
