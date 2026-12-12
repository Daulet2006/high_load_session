// Command inventory-service owns products and stock, sharded over several
// PostgreSQL databases. It reserves stock for orders (Kafka), serves price and
// availability (gRPC) and runs the hold expirer when it is the elected leader.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	inventoryv1 "omnistock/gen/omnistock/inventory/v1"
	"omnistock/pkg/election"
	"omnistock/pkg/envx"
	"omnistock/pkg/events"
	"omnistock/pkg/httpx"
	"omnistock/pkg/kafkax"
	"omnistock/pkg/logx"
	"omnistock/pkg/outbox"
	"omnistock/pkg/pgxx"
	"omnistock/services/inventory-service/internal/api"
	"omnistock/services/inventory-service/internal/messaging"
	"omnistock/services/inventory-service/internal/service"
	"omnistock/services/inventory-service/internal/store"
)

func main() {
	logx.Setup("inventory-service")
	if err := run(); err != nil {
		slog.Error("inventory-service stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	host, _ := os.Hostname()
	instance := envx.String("INSTANCE_ID", host)
	slog.SetDefault(slog.Default().With("instance", instance))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// --- shards
	var shards []*store.Shard
	for i, url := range envx.List("SHARD_URLS", "postgres://app:app@localhost:5443/inventory,postgres://app:app@localhost:5444/inventory") {
		pool, err := pgxx.Connect(ctx, url, 20)
		if err != nil {
			return err
		}
		defer pool.Close()
		sh := &store.Shard{ID: i, Name: fmt.Sprintf("shard-%d", i), Pool: pool}
		if err := sh.Migrate(ctx); err != nil {
			return err
		}
		shards = append(shards, sh)
	}
	slog.Info("shards ready", "count", len(shards))

	svc := service.New(shards, envx.Duration("HOLD_TTL", 60*time.Second), envx.String("WAREHOUSE", "ALA-1"), instance)
	brokers := envx.List("KAFKA_BROKERS", "localhost:29092")
	writer := kafkax.NewWriter(brokers)
	defer writer.Close()

	// --- etcd leader election
	etcd, err := clientv3.New(clientv3.Config{
		Endpoints:   envx.List("ETCD_ENDPOINTS", "localhost:2379"),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer etcd.Close()
	elector := election.New(etcd, "inventory-leader", instance, envx.Int("LEADER_TTL", 5))
	var stall atomic.Int64

	g, gctx := errgroup.WithContext(ctx)

	// HTTP
	srv := httpx.Server(envx.String("HTTP_ADDR", ":8080"), api.NewHTTP(svc, elector, &stall))
	g.Go(func() error {
		slog.Info("http listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	// gRPC
	grpcSrv := grpc.NewServer()
	inventoryv1.RegisterInventoryServiceServer(grpcSrv, api.NewGRPC(svc))
	lis, err := net.Listen("tcp", envx.String("GRPC_ADDR", ":9090"))
	if err != nil {
		return err
	}
	g.Go(func() error {
		slog.Info("grpc listening", "addr", lis.Addr().String())
		return grpcSrv.Serve(lis)
	})
	g.Go(func() error { // graceful shutdown
		<-gctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		grpcSrv.GracefulStop()
		return srv.Shutdown(sctx)
	})

	// Kafka consumers: every instance consumes, partitions are split between them.
	g.Go(func() error {
		return kafkax.RunGroup(gctx, kafkax.ConsumerConfig{
			Brokers: brokers, GroupID: "inventory-service",
			Topics: []string{events.TopicOrderEvents}, Workers: envx.Int("CONSUMER_WORKERS", 3),
		}, messaging.OrderEvents(svc))
	})

	// Leader-only work: outbox relays (one per shard, keeps a single publisher
	// so per-key order is preserved) and the hold expirer.
	g.Go(func() error {
		return elector.Run(gctx, func(lctx context.Context, l election.Leadership) error {
			lg, lgctx := errgroup.WithContext(lctx)
			for _, sh := range shards {
				relay := outbox.NewRelay(sh.Name, sh.Pool, writer)
				lg.Go(func() error { return relay.Run(lgctx) })
			}
			lg.Go(func() error { return runExpirer(lgctx, svc, l, &stall) })
			return lg.Wait()
		})
	})

	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	slog.Info("shutdown complete")
	return nil
}

// runExpirer releases expired holds every second while this instance leads.
func runExpirer(ctx context.Context, svc *service.Service, l election.Leadership, stall *atomic.Int64) error {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		if sec := stall.Swap(0); sec > 0 {
			// Simulated stop-the-world pause: stop renewing the lease and sleep
			// WITHOUT looking at ctx, like a process frozen by GC. Meanwhile
			// another instance becomes leader with a higher token.
			slog.Warn("[PAUSE] simulating a frozen leader", "seconds", sec, "fencingToken", l.Token)
			l.Abandon()
			time.Sleep(time.Duration(sec) * time.Second)
			// The zombie wakes up and writes as if it were still the leader.
			_, err := svc.ExpireOnce(context.Background(), l.Token)
			if errors.Is(err, store.ErrFenced) {
				slog.Error("[FENCED] stale leader write rejected by the database", "myToken", l.Token)
			} else {
				slog.Warn("zombie write result", "err", err)
			}
			return store.ErrFenced
		}
		n, err := svc.ExpireOnce(ctx, l.Token)
		if errors.Is(err, store.ErrFenced) {
			slog.Error("[FENCED] a newer leader exists, stepping down", "myToken", l.Token)
			return err
		}
		if err != nil && ctx.Err() == nil {
			slog.Error("expirer failed", "err", err)
		}
		if n > 0 {
			slog.Info("expired holds", "count", n)
		}
	}
}
