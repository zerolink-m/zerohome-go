//go:build linux && staging_cluster

// Package staging runs a synthetic cluster lifecycle against disposable MySQL.
// It is not a cluster bootstrapper and never loads cameras, providers, or app
// configuration. Building with the tag alone does not start anything.
package staging

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	// Use a scheduler-recognized global key without implementing its real task.
	// This key is reserved for the fixture within its disposable database only.
	syntheticFunction = "healthcheck" // Resource 0, selected by the scheduler.
	heartbeatInterval = time.Second
	nodeWriteTimeout  = 2 * time.Second
)

// Config identifies a disposable node. The caller must exclusively own the
// identity path for the run, with an existing trusted parent directory.
// RequestedNodeID applies only when provisioning a missing file; when empty,
// identity.Provision generates a node ID.
type Config struct {
	IdentityPath    string
	RequestedNodeID string
}

// Coordinator owns one synthetic worker lifecycle. Construct it with New and
// do not copy it. Use a fresh Coordinator for each disposable run.
type Coordinator struct {
	store  store.Store
	cfg    Config
	used   atomic.Bool
	active atomic.Pointer[store.ClusterLease]
}

// New binds a caller-owned MySQL pool with the nodes and assignments tables
// already provisioned. The caller must verify that the database is disposable
// and isolated from real workloads. New does no I/O and does not own the pool.
func New(db *sql.DB, cfg Config) (*Coordinator, error) {
	if db == nil || cfg.IdentityPath == "" {
		return nil, errors.New("cluster staging requires MySQL and an explicit identity path")
	}
	return &Coordinator{store: store.Store{DB: db}, cfg: cfg}, nil
}

// ActiveLease reports the synthetic worker's acquisition token while its hook
// is active. The expiry is from acquisition, not the current database expiry.
// This is an observation of local work, not a check of database ownership.
func (c *Coordinator) ActiveLease() (store.ClusterLease, bool) {
	if lease := c.active.Load(); lease != nil {
		return *lease, true
	}
	return store.ClusterLease{}, false
}

// Run registers the local identity, then starts heartbeats and reconciles one
// in-memory worker using the MySQL lease clock. The worker does not do real
// health checks, and registration advertises no real capabilities. Cancel ctx
// and wait for Run before discarding the pool or the fixture. A failed heartbeat
// or runtime error stops the run; runtime cleanup errors are returned as well.
// Ordinary cancellation returns ctx.Err() and normally releases an active
// lease through the runner. After fencing or an ambiguous DB write, expiration
// is the fallback. Run is single-use, even if startup fails.
//
// The node row and the identity file are left in the fixture for inspection;
// there is no deregistration or durable identity promotion. Only the in-memory
// pending bit is cleared after registration commits, so a newly provisioned
// identity file is unsuitable for anything other than this disposable fixture.
func (c *Coordinator) Run(ctx context.Context) (err error) {
	if !c.used.CompareAndSwap(false, true) {
		return errors.New("cluster staging coordinator already used")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	local, err := identity.Provision(c.cfg.IdentityPath, c.cfg.RequestedNodeID)
	if err != nil {
		return fmt.Errorf("provision staging cluster identity: %w", err)
	}

	ctxRun, stop := context.WithCancel(ctx)
	defer stop()
	var runtimeErr error // Runtime reports serially; read only after it joins.
	rt, err := runtime.New(store.ClusterLeaseDBClock{Store: c.store}, runtime.Config{
		Worker: worker.Config{
			NodeID: local.NodeID, TTL: 8 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second,
		},
		Interval: 100 * time.Millisecond, SnapshotTimeout: time.Second,
		OnError: func(err error) {
			// Cancellation may interrupt acquisition/start. Don't suppress joined
			// errors: those can represent failed stop or release during shutdown.
			if ctxRun.Err() != nil && isCancellation(err, ctxRun.Err()) {
				return
			}
			runtimeErr = errors.Join(runtimeErr, err)
			stop()
		},
	}, func(context.Context) (runtime.Snapshot, error) {
		return runtime.Snapshot{Enabled: map[string]bool{syntheticFunction: true}}, nil
	}, map[string]worker.Hooks{syntheticFunction: {
		Start: func(_ context.Context, lease store.ClusterLease) error {
			c.active.Store(&lease)
			return nil
		},
		Stop: func(context.Context, store.ClusterLease) error {
			c.active.Store(nil)
			return nil
		},
	}})
	if err != nil {
		return err
	}

	ad := store.ClusterNodeAdvertisement{Version: "staging-cluster"}
	startedAt := time.Now().Unix()
	op, cancel := context.WithTimeout(ctxRun, nodeWriteTimeout)
	err = c.store.RegisterClusterNode(op, local, ad, startedAt)
	cancel()
	if err != nil {
		return fmt.Errorf("register staging cluster node: %w", err)
	}
	local.Pending = false

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = rt.Run(ctxRun) // The fresh runtime returns only its cancellation; OnError handles job errors.
	}()
	defer func() {
		stop()
		<-done
		if runtimeErr != nil {
			err = errors.Join(err, runtimeErr)
		}
	}()

	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for ctxRun.Err() == nil {
		select {
		case <-ctxRun.Done():
		case <-ticker.C:
			op, cancel := context.WithTimeout(ctxRun, nodeWriteTimeout)
			err := c.store.HeartbeatClusterNode(op, local, ad, startedAt, time.Now().Unix())
			cancel()
			if err != nil && !(ctxRun.Err() != nil && isCancellation(err, ctxRun.Err())) {
				return fmt.Errorf("heartbeat staging cluster node: %w", err)
			}
		}
	}
	return ctx.Err()
}

// Match a cancellation through ordinary wrapping, but never through a join.
func isCancellation(err, cause error) bool {
	for err != nil {
		if err == cause {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}
