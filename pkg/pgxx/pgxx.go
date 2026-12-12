// Package pgxx contains PostgreSQL helpers on top of pgx: connecting with
// retries, running a function in a transaction with a chosen isolation level,
// and retrying serialization failures.
package pgxx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"omnistock/pkg/retry"
)

// Connect opens a pool and waits (up to ~60s) until the database answers.
func Connect(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	for i := 0; i < 60; i++ {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err = pool.Ping(pctx)
		cancel()
		if err == nil {
			return pool, nil
		}
		slog.Warn("database not ready, retrying", "host", cfg.ConnConfig.Host, "err", err)
		if !retry.Sleep(ctx, time.Second) {
			break
		}
	}
	pool.Close()
	return nil, fmt.Errorf("connect %s: %w", cfg.ConnConfig.Host, err)
}

// InTx runs fn in a transaction with the given isolation level and commits it
// if fn returns nil; otherwise it rolls back.
func InTx(ctx context.Context, pool *pgxpool.Pool, iso pgx.TxIsoLevel, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: iso}, fn)
}

// IsSerializationFailure reports SQLSTATE 40001 (serialization_failure) or
// 40P01 (deadlock_detected): the transaction was aborted by the database to
// keep isolation guarantees and is safe to retry from the beginning.
func IsSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// IsUniqueViolation reports SQLSTATE 23505.
func IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// Serializable runs fn in a SERIALIZABLE transaction and retries it when
// PostgreSQL aborts it with a serialization failure. It returns the number of
// attempts that were needed.
func Serializable(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) (int, error) {
	p := retry.Policy{Attempts: 20, Base: 5 * time.Millisecond, Max: 200 * time.Millisecond}
	attempts := 0
	err := retry.Do(ctx, p, func(n int) error {
		attempts = n
		err := InTx(ctx, pool, pgx.Serializable, fn)
		if err != nil && !IsSerializationFailure(err) {
			return retry.Permanent(err)
		}
		return err
	})
	return attempts, err
}
