// Command order-service accepts orders from all sales channels and
// orchestrates the order saga (inventory -> payment -> confirm/compensate).
package main

// KAFKA: reads inventory.events, payment.events; sends order.events, payment.commands
// DB: PostgreSQL primary and replica
// GRPC: calls inventory-service

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"omnistock/order-service/internal/api"
	"omnistock/order-service/internal/envx"
	"omnistock/order-service/internal/events"
	"omnistock/order-service/internal/httpx"
	"omnistock/order-service/internal/invclient"
	"omnistock/order-service/internal/kafkax"
	"omnistock/order-service/internal/logx"
	"omnistock/order-service/internal/messaging"
	"omnistock/order-service/internal/outbox"
	"omnistock/order-service/internal/pgxx"
	"omnistock/order-service/internal/service"
	"omnistock/order-service/internal/store"
)

func main() {
	logx.Setup("order-service")
	if err := run(); err != nil {
		slog.Error("order-service stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	primary, err := pgxx.Connect(ctx, envx.String("PRIMARY_URL", "postgres://app:app@localhost:5441/orders"), 30)
	if err != nil {
		return err
	}
	defer primary.Close()
	replica, err := pgxx.Connect(ctx, envx.String("REPLICA_URL", "postgres://app:app@localhost:5446/orders"), 30)
	if err != nil {
		return err
	}
	defer replica.Close()
	st := &store.Store{Primary: primary, Replica: replica}
	if err := st.Migrate(ctx); err != nil {
		return err
	}

	inv, err := invclient.New(envx.List("INVENTORY_GRPC", "localhost:9191,localhost:9192"))
	if err != nil {
		return err
	}
	defer inv.Close()
	svc := service.New(st, inv)

	brokers := envx.List("KAFKA_BROKERS", "localhost:29092")
	writer := kafkax.NewWriter(brokers)
	defer writer.Close()

	g, gctx := errgroup.WithContext(ctx)
	srv := httpx.Server(envx.String("HTTP_ADDR", ":8080"), api.New(svc))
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
	// Relay publishes outbox rows to Kafka.
	g.Go(func() error { return outbox.NewRelay("orders", primary, writer).Run(gctx) })
	// Consumes inventory and payment events; offset is committed after the handler.
	g.Go(func() error {
		return kafkax.RunGroup(gctx, kafkax.ConsumerConfig{
			Brokers: brokers, GroupID: "order-service",
			Topics:  []string{events.TopicInventoryEvents, events.TopicPaymentEvents},
			Workers: envx.Int("CONSUMER_WORKERS", 3),
		}, messaging.Handler(svc))
	})
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	slog.Info("shutdown complete")
	return nil
}
