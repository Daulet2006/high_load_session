package service

import (
	"context"
	"errors"
	"time"

	"omnistock/services/order-service/internal/store"
)

// Consistency levels for reads.
const (
	// Eventual: read the replica. Cheap and scales, but may miss a write
	// that the replica has not replayed yet (replication lag).
	Eventual = "eventual"
	// ReadYourWrites: the client sends the WAL position (LSN) it got from its
	// own write. If the replica has replayed that far, read the replica;
	// otherwise read the primary. Without an LSN, a miss on the replica falls
	// back to the primary.
	ReadYourWrites = "ryw"
	// Strong: always read the primary (linearizable for a single row).
	Strong = "strong"
)

// ReadResult says which node served the read.
type ReadResult struct {
	Order    *store.Order
	ServedBy string
}

// GetOrder reads an order with the requested consistency.
func (s *Service) GetOrder(ctx context.Context, id, consistency, minLSN string) (*ReadResult, error) {
	switch consistency {
	case Strong:
		o, err := store.GetOrder(ctx, s.st.Primary, id, false)
		return &ReadResult{o, "primary"}, err
	case Eventual:
		o, err := store.GetOrder(ctx, s.st.Replica, id, false)
		return &ReadResult{o, "replica"}, err
	}
	// read-your-writes
	if minLSN != "" {
		var caughtUp bool
		err := s.st.Replica.QueryRow(ctx,
			`SELECT COALESCE(pg_last_wal_replay_lsn() >= $1::pg_lsn, false)`, minLSN).Scan(&caughtUp)
		if err == nil && caughtUp {
			o, err := store.GetOrder(ctx, s.st.Replica, id, false)
			return &ReadResult{o, "replica"}, err
		}
		o, err := store.GetOrder(ctx, s.st.Primary, id, false)
		return &ReadResult{o, "primary (replica behind " + minLSN + ")"}, err
	}
	o, err := store.GetOrder(ctx, s.st.Replica, id, false)
	if errors.Is(err, store.ErrNotFound) {
		o, err = store.GetOrder(ctx, s.st.Primary, id, false)
		return &ReadResult{o, "primary (fallback: not on replica yet)"}, err
	}
	return &ReadResult{o, "replica"}, err
}

// ListOrders reads a page from the replica.
func (s *Service) ListOrders(ctx context.Context, f store.ListFilter) ([]*store.Order, error) {
	return store.ListOrders(ctx, s.st.Replica, f)
}

// History reads the timeline from the primary (it is small and should be fresh).
func (s *Service) History(ctx context.Context, id string) ([]map[string]any, error) {
	return store.History(ctx, s.st.Primary, id)
}

// Stats is an analytical query: it runs on the replica so it never slows
// down order placement on the primary.
func (s *Service) Stats(ctx context.Context) ([]map[string]any, error) {
	return store.Stats(ctx, s.st.Replica)
}

// Replication reports the state of streaming replication as seen by the
// primary (pg_stat_replication) and by the replica.
func (s *Service) Replication(ctx context.Context) map[string]any {
	out := map[string]any{}
	rows, err := s.st.Primary.Query(ctx, `
		SELECT application_name, client_addr::text, state, sync_state,
		       sent_lsn::text, replay_lsn::text,
		       COALESCE(pg_wal_lsn_diff(sent_lsn, replay_lsn), 0)::bigint,
		       COALESCE(EXTRACT(EPOCH FROM replay_lag) * 1000, 0)::float8
		FROM pg_stat_replication`)
	if err == nil {
		var replicas []map[string]any
		for rows.Next() {
			var app, addr, state, sync, sent, replay string
			var lagBytes int64
			var lagMs float64
			if err := rows.Scan(&app, &addr, &state, &sync, &sent, &replay, &lagBytes, &lagMs); err == nil {
				replicas = append(replicas, map[string]any{"application": app, "addr": addr, "state": state,
					"syncState": sync, "sentLsn": sent, "replayLsn": replay, "lagBytes": lagBytes, "replayLagMs": lagMs})
			}
		}
		rows.Close()
		out["primary"] = map[string]any{"replicas": replicas}
	} else {
		out["primaryError"] = err.Error()
	}
	var syncNames, primaryLSN string
	_ = s.st.Primary.QueryRow(ctx, `SELECT current_setting('synchronous_standby_names'), pg_current_wal_lsn()::text`).
		Scan(&syncNames, &primaryLSN)
	out["synchronousStandbyNames"] = syncNames
	out["primaryLsn"] = primaryLSN

	var inRecovery bool
	var replayLSN, delay string
	var lag *float64
	err = s.st.Replica.QueryRow(ctx, `SELECT pg_is_in_recovery(), COALESCE(pg_last_wal_replay_lsn()::text, ''),
		EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()),
		current_setting('recovery_min_apply_delay')`).Scan(&inRecovery, &replayLSN, &lag, &delay)
	if err == nil {
		out["replica"] = map[string]any{"inRecovery": inRecovery, "replayLsn": replayLSN,
			"secondsSinceLastReplayedTx": lag, "recoveryMinApplyDelay": delay}
	} else {
		out["replicaError"] = err.Error()
	}
	out["checkedAt"] = time.Now().UTC()
	return out
}
