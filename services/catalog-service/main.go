// Command catalog-service builds the product search in MongoDB from Kafka events.
package main

// KAFKA: reads product.catalog and stock.changes
// DB: MongoDB

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"omnistock/catalog-service/internal/catalog"
	"omnistock/catalog-service/internal/envx"
	"omnistock/catalog-service/internal/events"
	eventsv1 "omnistock/catalog-service/internal/gen/omnistock/events/v1"
	"omnistock/catalog-service/internal/httpx"
	"omnistock/catalog-service/internal/kafkax"
	"omnistock/catalog-service/internal/logx"
)

func main() {
	logx.Setup("catalog-service")
	if err := run(); err != nil {
		slog.Error("catalog-service stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cat, err := catalog.Open(ctx, envx.String("MONGO_URI", "mongodb://localhost:27021/?directConnection=true"),
		envx.String("MONGO_DB", "catalog"), envx.String("READ_PREFERENCE", "secondaryPreferred"))
	if err != nil {
		return err
	}
	defer cat.Close(context.Background())
	slog.Info("mongo ready", "collection", cat.Describe())

	g, gctx := errgroup.WithContext(ctx)
	srv := httpx.Server(envx.String("HTTP_ADDR", ":8080"), routes(cat))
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
	// Consumes product.catalog and stock.changes into MongoDB; offset commits after the write.
	g.Go(func() error {
		return kafkax.RunGroup(gctx, kafkax.ConsumerConfig{
			Brokers: envx.List("KAFKA_BROKERS", "localhost:29092"), GroupID: "catalog-service",
			Topics:  []string{events.TopicProductCatalog, events.TopicStockChanges},
			Workers: envx.Int("CONSUMER_WORKERS", 3),
		}, func(ctx context.Context, m kafka.Message) error {
			switch m.Topic {
			case events.TopicProductCatalog:
				var ev eventsv1.ProductUpserted
				if err := proto.Unmarshal(m.Value, &ev); err != nil {
					return kafkax.Poison(err)
				}
				return cat.ApplyProduct(ctx, &ev)
			case events.TopicStockChanges:
				var ev eventsv1.StockChanged
				if err := proto.Unmarshal(m.Value, &ev); err != nil {
					return kafkax.Poison(err)
				}
				return cat.ApplyStock(ctx, &ev)
			}
			return nil
		})
	})
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func routes(cat *catalog.Catalog) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", httpx.Healthz)
	// GET /catalog/products?q=iphone&category=phones&minPrice=&maxPrice=&inStock=true&attr.color=black&sort=-price&limit=20
	mux.HandleFunc("GET /catalog/products", func(w http.ResponseWriter, r *http.Request) {
		v := r.URL.Query()
		q := catalog.Query{Text: v.Get("q"), Category: v.Get("category"), Sort: v.Get("sort"),
			MinPrice: int64(num(v.Get("minPrice"))), MaxPrice: int64(num(v.Get("maxPrice"))),
			InStock: v.Get("inStock") == "true", Attributes: map[string]string{}, Limit: int64(num(v.Get("limit")))}
		if q.Limit <= 0 || q.Limit > 200 {
			q.Limit = 50
		}
		for k, vals := range v {
			if a, ok := strings.CutPrefix(k, "attr."); ok && len(vals) > 0 {
				q.Attributes[a] = vals[0]
			}
		}
		items, err := cat.Search(r.Context(), q)
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"count": len(items), "items": items})
	})
	mux.HandleFunc("GET /catalog/products/{sku}", func(w http.ResponseWriter, r *http.Request) {
		doc, err := cat.Get(r.Context(), r.PathValue("sku"))
		if errors.Is(err, mongo.ErrNoDocuments) {
			httpx.Error(w, http.StatusNotFound, "not in catalog (yet?)")
			return
		}
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, doc)
	})
	mux.HandleFunc("GET /catalog/facets", func(w http.ResponseWriter, r *http.Request) {
		f, err := cat.Facets(r.Context(), r.URL.Query().Get("category"))
		if err != nil {
			httpx.Error(w, http.StatusInternalServerError, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, f)
	})
	mux.HandleFunc("GET /admin/replicaset", func(w http.ResponseWriter, r *http.Request) {
		st, err := cat.ReplicaSet(r.Context())
		if err != nil {
			httpx.Error(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		httpx.JSON(w, http.StatusOK, st)
	})
	return httpx.Recover(mux)
}

func num(s string) int {
	v, _ := strconv.Atoi(s)
	return v
}
