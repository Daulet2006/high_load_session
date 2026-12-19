// Command payment-service is a mock payment provider on a double-entry ledger.
package main

// KAFKA: reads payment.commands; sends payment.events
// DB: PostgreSQL payments

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"omnistock/payment-service/internal/api"
	"omnistock/payment-service/internal/envx"
	"omnistock/payment-service/internal/events"
	eventsv1 "omnistock/payment-service/internal/gen/omnistock/events/v1"
	"omnistock/payment-service/internal/httpx"
	"omnistock/payment-service/internal/kafkax"
	"omnistock/payment-service/internal/ledger"
	"omnistock/payment-service/internal/logx"
	"omnistock/payment-service/internal/outbox"
	"omnistock/payment-service/internal/pgxx"
)

func main() {
	logx.Setup("payment-service")
	if err := run(); err != nil {
		slog.Error("payment-service stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxx.Connect(ctx, envx.String("DATABASE_URL", "postgres://app:app@localhost:5445/payments"), 40)
	if err != nil {
		return err
	}
	defer pool.Close()
	l := ledger.New(pool, int64(envx.Int("INITIAL_BALANCE", 5_000_000)), ledger.Chaos{
		FailRate: envx.Float("FAIL_RATE", 0), DelayMs: envx.Int("DELAY_MS", 0)})
	if err := l.Migrate(ctx); err != nil {
		return err
	}

	brokers := envx.List("KAFKA_BROKERS", "localhost:29092")
	writer := kafkax.NewWriter(brokers)
	defer writer.Close()

	g, gctx := errgroup.WithContext(ctx)
	srv := httpx.Server(envx.String("HTTP_ADDR", ":8080"), api.New(l))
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
	g.Go(func() error { return outbox.NewRelay("payments", pool, writer).Run(gctx) })
	// Consumes payment.commands; offset commits after the handler, duplicates are skipped by the inbox.
	g.Go(func() error {
		return kafkax.RunGroup(gctx, kafkax.ConsumerConfig{
			Brokers: brokers, GroupID: "payment-service",
			Topics: []string{events.TopicPaymentCommands}, Workers: envx.Int("CONSUMER_WORKERS", 3),
		}, func(ctx context.Context, m kafka.Message) error {
			var cmd eventsv1.PaymentCommand
			if err := proto.Unmarshal(m.Value, &cmd); err != nil {
				return kafkax.Poison(err)
			}
			return l.HandleCommand(ctx, &cmd, m.Topic)
		})
	})
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
