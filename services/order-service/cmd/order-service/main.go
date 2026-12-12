// Command order-service accepts orders from all sales channels and
// orchestrates the order saga (inventory -> payment -> confirm/compensate).
package main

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

	"omnistock/pkg/envx"
	"omnistock/pkg/events"
	"omnistock/pkg/httpx"
	"omnistock/pkg/kafkax"
	"omnistock/pkg/logx"
	"omnistock/pkg/outbox"
	"omnistock/pkg/pgxx"
	"omnistock/services/order-service/internal/api"
	"omnistock/services/order-service/internal/invclient"
	"omnistock/services/order-service/internal/messaging"
	"omnistock/services/order-service/internal/service"
	"omnistock/services/order-service/internal/store"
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
	replica, err := pgxx.Connect(ctx, envx.String("REPLICA_URL", "postgres://app:app@localhost:5442/orders"), 30)
	if err != nil {
		return err
	}
	defer replica.Close()
	st := &store.Store{Primary: primary, Replica: replica}
	if err := st.Migrate(ctx); err != nil {
		return err
	}

	inv, err := invclient.New(envx.List("INVENTORY_GRPC", "localhost:9091"))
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
	g.Go(func() error { return outbox.NewRelay("orders", primary, writer).Run(gctx) })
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
