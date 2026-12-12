// Package election implements leader election on top of etcd.
//
// etcd is a replicated key-value store that uses the Raft consensus algorithm:
// a write is committed only when a majority (2 of 3 nodes) has it, so the
// cluster agrees on one value even if a node fails, and it refuses writes
// rather than diverge when it has no majority (CP in CAP terms).
//
// Election: every candidate creates a key under one prefix, attached to a lease
// (TTL). The key with the lowest creation revision is the leader. If the
// leader dies, it stops refreshing its lease, etcd deletes the key after the
// TTL, and the next candidate becomes leader.
//
// Fencing token: the leader key's creation revision grows with every new
// leader. Writers pass it to the storage, which rejects writes with a token
// lower than the highest one seen. So a paused "zombie" ex-leader that wakes
// up and still believes it is the leader cannot corrupt data.
package election

import (
	"context"
	"log/slog"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"omnistock/pkg/retry"
)

// Leadership is handed to the work function while this process leads.
type Leadership struct {
	Token int64 // fencing token: revision of our leader key
	// Abandon stops refreshing the lease WITHOUT telling the work function,
	// to simulate a long GC pause / network partition in the demo.
	Abandon func()
}

// Status is a snapshot for the /admin endpoints.
type Status struct {
	Election  string    `json:"election"`
	Candidate string    `json:"candidate"`
	IsLeader  bool      `json:"isLeader"`
	Token     int64     `json:"fencingToken"`
	Since     time.Time `json:"since,omitzero"`
	Leader    string    `json:"currentLeader"`
}

// Elector runs one candidate in one election.
type Elector struct {
	cli       *clientv3.Client
	election  string
	candidate string
	ttl       int

	mu     sync.Mutex
	status Status
}

// New creates an elector. ttl is the lease TTL in seconds (failover time).
func New(cli *clientv3.Client, election, candidate string, ttl int) *Elector {
	return &Elector{cli: cli, election: election, candidate: candidate, ttl: ttl,
		status: Status{Election: election, Candidate: candidate}}
}

// Status returns the current status, asking etcd who leads.
func (e *Elector) Status(ctx context.Context) Status {
	e.mu.Lock()
	s := e.status
	e.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	resp, err := e.cli.Get(ctx, e.prefix(), clientv3.WithFirstCreate()...)
	if err == nil && len(resp.Kvs) > 0 {
		s.Leader = string(resp.Kvs[0].Value)
	}
	return s
}

func (e *Elector) prefix() string { return "/omnistock/election/" + e.election + "/" }

// Run campaigns until ctx ends. Each time this process wins, work is called
// with a context that is cancelled as soon as leadership is lost.
func (e *Elector) Run(ctx context.Context, work func(ctx context.Context, l Leadership) error) error {
	for ctx.Err() == nil {
		sess, err := concurrency.NewSession(e.cli, concurrency.WithTTL(e.ttl), concurrency.WithContext(ctx))
		if err != nil {
			slog.Error("etcd session failed", "err", err)
			retry.Sleep(ctx, time.Second)
			continue
		}
		el := concurrency.NewElection(sess, e.prefix())
		slog.Info("campaigning for leadership", "election", e.election, "candidate", e.candidate)
		if err := el.Campaign(ctx, e.candidate); err != nil {
			_ = sess.Close()
			if ctx.Err() == nil {
				slog.Error("campaign failed", "err", err)
				retry.Sleep(ctx, time.Second)
			}
			continue
		}
		token := el.Rev()
		e.setStatus(true, token)
		slog.Info("[LEADER] became leader", "election", e.election, "fencingToken", token)

		lctx, cancel := context.WithCancel(ctx)
		go func() {
			select {
			case <-sess.Done(): // lease lost (etcd unreachable, pause, Abandon)
				slog.Warn("[LEADER] etcd session expired, stepping down", "election", e.election)
				cancel()
			case <-lctx.Done():
			}
		}()
		err = work(lctx, Leadership{Token: token, Abandon: sess.Orphan})
		cancel()
		e.setStatus(false, token)
		rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = el.Resign(rctx)
		rcancel()
		_ = sess.Close()
		slog.Warn("[LEADER] leadership ended", "election", e.election, "err", err)
		retry.Sleep(ctx, 500*time.Millisecond)
	}
	return nil
}

func (e *Elector) setStatus(leader bool, token int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.status.IsLeader = leader
	e.status.Token = token
	if leader {
		e.status.Since = time.Now()
	} else {
		e.status.Since = time.Time{}
	}
}
