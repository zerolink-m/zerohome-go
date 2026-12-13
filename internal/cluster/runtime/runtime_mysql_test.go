package runtime

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	runtimeMySQLTTL      = 5 * time.Second
	runtimeMySQLRenew    = time.Second
	runtimeMySQLFailover = 2 * time.Second
	runtimeMySQLCamera   = 42
)

// TestRuntimeMySQLFailover runs two logical nodes (independent runtimes,
// holders and SQL pools) against one disposable MySQL schema. The hooks model
// only an in-memory worker lifecycle: no camera, subprocess or other service.
func TestRuntimeMySQLFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	open := runtimeMySQLSchema(t, ctx)
	control := open()
	const assignment = " FROM assignments WHERE `function` = 'ingest' AND resource_id = ?"
	read := func() (owner, holder sql.NullString, generation, expires int64) {
		t.Helper()
		err := control.QueryRowContext(ctx, "SELECT owner_node_id, holder, generation, expires_at"+assignment, runtimeMySQLCamera).
			Scan(&owner, &holder, &generation, &expires)
		if err != nil {
			t.Fatal(err)
		}
		return
	}
	assertOwner := func(lease store.ClusterLease) {
		t.Helper()
		owner, holder, gen, _ := read()
		if !owner.Valid || owner.String != lease.OwnerNodeID || !holder.Valid || holder.String != lease.Holder || gen != lease.Generation {
			t.Fatalf("MySQL owner=%v holder=%v generation=%d; want %s/%s generation %d", owner, holder, gen, lease.OwnerNodeID, lease.Holder, lease.Generation)
		}
	}

	probe := newRuntimeMySQLProbe(runtimeMySQLCamera, 2)
	var unblock sync.Once
	finishDrain := func() { unblock.Do(func() { close(probe.drain) }) }
	ready := make(chan struct{}, 2)
	begin := make(chan struct{})
	nodes := make(map[string]*runtimeMySQLNode)
	for _, id := range []string{"node-a", "node-b"} {
		node := &runtimeMySQLNode{repo: &runtimeMySQLRepo{ClusterLeaseDBClock: store.ClusterLeaseDBClock{Store: store.Store{DB: open()}}}, done: make(chan struct{})}
		nodes[id] = node
		firstPass := true // Snapshot calls are serialized by the runtime.
		rt, err := New(node.repo, Config{
			Worker: worker.Config{NodeID: id, Holder: id + "-process", TTL: runtimeMySQLTTL,
				RenewInterval: runtimeMySQLRenew, StopTimeout: 2 * time.Second},
			Interval: 30 * time.Millisecond, SnapshotTimeout: time.Second,
			OnError: func(err error) { node.errors = append(node.errors, err) },
		}, func(ctx context.Context) (Snapshot, error) {
			if firstPass {
				firstPass = false
				ready <- struct{}{}
				select {
				case <-begin:
				case <-ctx.Done():
					return Snapshot{}, ctx.Err()
				}
			}
			return Snapshot{Enabled: map[string]bool{"ingest": true}, CameraIDs: map[string][]int64{"ingest": {runtimeMySQLCamera}}}, nil
		}, map[string]worker.Hooks{"ingest": probe.hooks()})
		if err != nil {
			t.Fatal(err)
		}
		var nodeCtx context.Context
		nodeCtx, node.cancel = context.WithCancel(ctx)
		go func() {
			node.runErr = rt.Run(nodeCtx)
			close(node.done)
		}()
		t.Cleanup(func() {
			finishDrain()
			node.cancel()
			select {
			case <-node.done:
			case <-time.After(4 * time.Second):
				t.Errorf("%s did not exit during cleanup", id)
			}
		})
	}
	for range nodes {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal("both runtimes did not reach initial contention")
		}
	}
	close(begin)
	first := probe.next(t, ctx, "start", 1)
	assertOwner(first.lease)
	incumbent := nodes[first.lease.OwnerNodeID]
	standbyID := "node-a"
	if first.lease.OwnerNodeID == standbyID {
		standbyID = "node-b"
	}
	standby := nodes[standbyID]
	waitRuntimeMySQL(t, ctx, "initial standby lease refusal", func() bool { return standby.repo.refusals.Load() > 0 })
	waitRuntimeMySQL(t, ctx, "incumbent renewal persisted", func() bool {
		_, _, _, expires := read()
		return expires > first.lease.ExpiresAt
	})

	// Hold the actual InnoDB row lock through expiry. The incumbent must fence
	// independently of blocked MySQL calls. Reserve takeover for the standby
	// without rewriting the live ownership token or accelerating its expiry.
	transition := time.Now()
	tx, err := control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var expires int64
	if err := tx.QueryRowContext(ctx, "SELECT expires_at"+assignment+" FOR UPDATE", runtimeMySQLCamera).Scan(&expires); err != nil {
		t.Fatal(err)
	}
	expiry := time.Unix(expires, 0)
	if _, err := tx.ExecContext(ctx, "UPDATE assignments SET transfer_node_id = ?, transfer_expires_at = ? WHERE `function` = 'ingest' AND resource_id = ?",
		standbyID, expiry.Add(runtimeMySQLTTL).Unix(), runtimeMySQLCamera); err != nil {
		t.Fatal(err)
	}
	fenceCtx, stopFence := context.WithDeadline(ctx, expiry)
	defer stopFence()
	stopped := probe.next(t, fenceCtx, "stop", 1)
	if stopped.lease != first.lease || !stopped.at.Before(expiry) {
		t.Fatalf("incumbent did not stop with its original token before expiry (%v): %+v", expiry, stopped)
	}
	// Unlock as soon as the database reaches natural expiry, without waiting
	// for requests that started before expiry to time out.
	waitRuntimeMySQL(t, ctx, "database lease expiry", func() bool {
		return runtimeMySQLNow(t, ctx, tx) >= expires
	})
	recovery := time.Now()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	failoverCtx, stopFailover := context.WithDeadline(ctx, expiry.Add(runtimeMySQLFailover))
	defer stopFailover()
	second := probe.next(t, failoverCtx, "start", 2)
	if second.lease.OwnerNodeID != standbyID || second.at.Before(expiry) || second.at.After(expiry.Add(runtimeMySQLFailover)) {
		t.Fatalf("standby did not take ownership within %s after natural expiry: %+v (expiry %v)", runtimeMySQLFailover, second, expiry)
	}
	assertOwner(second.lease)
	t.Logf("DB lock to standby start: %v (fenced %v before expiry, takeover %v after expiry and %v after DB recovery)",
		second.at.Sub(transition), expiry.Sub(stopped.at), second.at.Sub(expiry), second.at.Sub(recovery))

	// Keep the second worker active in Stop until a fresh, real contender
	// attempt is refused. Cancellation must not release while Stop is pending.
	cancelAt := time.Now()
	standby.cancel()
	cancelCtx, stopCancel := context.WithDeadline(ctx, cancelAt.Add(runtimeMySQLFailover))
	defer stopCancel()
	stopping := probe.next(t, cancelCtx, "drain", 2)
	if stopping.lease != second.lease {
		t.Fatalf("drain token does not match second acquisition: %+v", stopping.lease)
	}
	refusals := incumbent.repo.refusals.Load()
	waitRuntimeMySQL(t, cancelCtx, "contender refused during cancellation drain", func() bool {
		return incumbent.repo.refusals.Load() > refusals
	})
	assertOwner(second.lease)
	select {
	case <-standby.done:
		t.Fatal("canceled runtime returned before Stop completed")
	default:
	}
	finishDrain()
	if drained := probe.next(t, cancelCtx, "stop", 2); drained.lease != second.lease {
		t.Fatalf("stop token does not match second acquisition: %+v", drained.lease)
	}
	standby.join(t, cancelCtx)
	third := probe.next(t, cancelCtx, "start", 3)
	if third.lease.OwnerNodeID != first.lease.OwnerNodeID || !third.at.Before(time.Unix(second.lease.ExpiresAt, 0)) || third.at.After(cancelAt.Add(runtimeMySQLFailover)) {
		t.Fatalf("first node did not reacquire within %s and before the canceled lease's original expiry: %+v", runtimeMySQLFailover, third)
	}
	assertOwner(third.lease)
	t.Logf("intentional cancellation to peer start: %v", third.at.Sub(cancelAt))

	incumbent.cancel()
	if final := probe.next(t, ctx, "stop", 3); final.lease != third.lease {
		t.Fatalf("stop token does not match third acquisition: %+v", final.lease)
	}
	incumbent.join(t, ctx)
	owner, holder, gen, expires := read()
	if owner.Valid || holder.Valid || gen != 3 || expires != 0 {
		t.Fatalf("final lease not released: owner=%v holder=%v generation=%d expires=%d", owner, holder, gen, expires)
	}
	probe.mu.Lock()
	active, peak := probe.active, probe.peak
	probe.mu.Unlock()
	if active != 0 || peak != 1 || len(probe.events) != 0 {
		t.Fatalf("worker lifecycle: active=%d peak=%d extra events=%d; want active=0 peak=1 and no extra events", active, peak, len(probe.events))
	}
	fenced := 0
	for _, node := range nodes {
		for _, err := range node.errors { // Run joined; OnError is no longer writing.
			switch {
			case node == incumbent && errors.Is(err, worker.ErrFenced):
				fenced++
			case errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, worker.ErrFenced):
				// Acquisition attempts can time out while the InnoDB lock is held.
			default:
				t.Errorf("unexpected runtime error: %v", err)
			}
		}
	}
	if fenced != 1 {
		t.Fatalf("incumbent reported %d fence events; want 1", fenced)
	}
}

// Keep the renewal context live past expiry so a timeout cannot conceal a stale
// clock. Confirm that InnoDB is blocking the renewal before reaching expiry.
// This requires MySQL with performance_schema enabled and visible to the test user.
func TestRuntimeMySQLRejectsRenewalBlockedThroughExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	open := runtimeMySQLSchema(t, ctx)
	control, renewDB := open(), open()
	renewDB.SetMaxOpenConns(1)
	var connectionID int64
	if err := renewDB.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connectionID); err != nil {
		t.Fatal(err)
	}
	repo := store.ClusterLeaseDBClock{Store: store.Store{DB: renewDB}}
	const ttl = 3
	lease, err := repo.TryAcquireClusterLease(ctx, "ingest", runtimeMySQLCamera, "incumbent", "process", ttl)
	if err != nil || lease == nil {
		t.Fatalf("acquire: lease=%+v err=%v", lease, err)
	}

	tx, err := control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const assignment = " FROM assignments WHERE `function` = 'ingest' AND resource_id = ?"
	var updated int64
	if err := tx.QueryRowContext(ctx, "SELECT updated_at"+assignment+" FOR UPDATE", runtimeMySQLCamera).Scan(&updated); err != nil {
		t.Fatal(err)
	}
	type renewal struct {
		lease *store.ClusterLease
		err   error
	}
	result := make(chan renewal, 1)
	go func() {
		motion := true
		got, err := repo.RenewClusterLease(ctx, *lease, ttl, &motion)
		result <- renewal{got, err}
	}()
	waitRuntimeMySQL(t, ctx, "renewal waiting on the InnoDB row lock", func() bool {
		select {
		case got := <-result:
			t.Fatalf("renewal finished while the lock was held: lease=%+v err=%v", got.lease, got.err)
		default:
		}
		var blocked bool
		if err := control.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM performance_schema.data_lock_waits w
			JOIN performance_schema.threads t ON t.THREAD_ID = w.REQUESTING_THREAD_ID
			WHERE t.PROCESSLIST_ID = ?)`, connectionID).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if runtimeMySQLNow(t, ctx, tx) >= lease.ExpiresAt {
			t.Fatal("did not observe the renewal blocked before expiry")
		}
		return blocked
	})
	waitRuntimeMySQL(t, ctx, "database reaching the persisted expiry", func() bool {
		return runtimeMySQLNow(t, ctx, tx) >= lease.ExpiresAt
	})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-result:
		if got.lease != nil || got.err != nil {
			t.Fatalf("renewal after expiry: lease=%+v err=%v; want refusal, not success or a timeout", got.lease, got.err)
		}
	case <-ctx.Done():
		t.Fatal("renewal did not complete after unlock:", ctx.Err())
	}
	var owner, holder string
	var generation, expires, lastUpdate int64
	var motion bool
	if err := control.QueryRowContext(ctx, "SELECT owner_node_id, holder, generation, expires_at, updated_at, motion_active"+assignment, runtimeMySQLCamera).
		Scan(&owner, &holder, &generation, &expires, &lastUpdate, &motion); err != nil {
		t.Fatal(err)
	}
	if owner != lease.OwnerNodeID || holder != lease.Holder || generation != lease.Generation || expires != lease.ExpiresAt || lastUpdate != updated || motion {
		t.Fatalf("refused renewal changed row: owner=%s holder=%s generation=%d expiry=%d updated=%d motion=%t", owner, holder, generation, expires, lastUpdate, motion)
	}
}

func runtimeMySQLNow(t *testing.T, ctx context.Context, tx *sql.Tx) int64 {
	t.Helper()
	var now int64
	if err := tx.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// Observe actual refusal results without substituting any lease decisions.
type runtimeMySQLRepo struct {
	store.ClusterLeaseDBClock
	refusals atomic.Int64
}

func (r *runtimeMySQLRepo) TryAcquireClusterLease(ctx context.Context, function string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	lease, err := r.ClusterLeaseDBClock.TryAcquireClusterLease(ctx, function, id, node, holder, ttl)
	if lease == nil && err == nil {
		r.refusals.Add(1)
	}
	return lease, err
}

type runtimeMySQLNode struct {
	repo   *runtimeMySQLRepo
	cancel context.CancelFunc
	done   chan struct{}
	runErr error
	errors []error
}

func (n *runtimeMySQLNode) join(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-n.done:
		if n.runErr != context.Canceled {
			t.Fatalf("Run returned %v, want context.Canceled", n.runErr)
		}
	case <-ctx.Done():
		t.Fatal("waiting for runtime exit:", ctx.Err())
	}
}

type runtimeMySQLEvent struct {
	kind  string
	lease store.ClusterLease
	at    time.Time
}

type runtimeMySQLProbe struct {
	mu                      sync.Mutex
	active, peak            int
	events                  chan runtimeMySQLEvent
	drain                   chan struct{}
	camera, drainGeneration int64
}

func newRuntimeMySQLProbe(camera, drainGeneration int64) *runtimeMySQLProbe {
	return &runtimeMySQLProbe{events: make(chan runtimeMySQLEvent, 16), drain: make(chan struct{}), camera: camera, drainGeneration: drainGeneration}
}

func (p *runtimeMySQLProbe) mark(kind string, lease store.ClusterLease, delta int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active += delta
	p.peak = max(p.peak, p.active)
	select {
	case p.events <- runtimeMySQLEvent{kind, lease, time.Now()}:
		return nil
	default:
		return fmt.Errorf("worker event buffer exhausted at %s generation %d", kind, lease.Generation)
	}
}

func (p *runtimeMySQLProbe) hooks() worker.Hooks {
	return worker.Hooks{
		Start: func(_ context.Context, lease store.ClusterLease) error { return p.mark("start", lease, 1) },
		Stop: func(ctx context.Context, lease store.ClusterLease) error {
			if lease.Generation == p.drainGeneration {
				if err := p.mark("drain", lease, 0); err != nil {
					return err
				}
				select {
				case <-p.drain:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return p.mark("stop", lease, -1)
		},
	}
}

func (p *runtimeMySQLProbe) next(t *testing.T, ctx context.Context, kind string, generation int64) runtimeMySQLEvent {
	t.Helper()
	select {
	case event := <-p.events:
		if event.kind != kind || event.lease.Generation != generation || event.lease.Function != "ingest" || event.lease.ResourceID != p.camera {
			t.Fatalf("worker event %+v; want %s for ingest/%d generation %d", event, kind, p.camera, generation)
		}
		return event
	case <-ctx.Done():
		t.Fatalf("waiting for worker %s generation %d: %v", kind, generation, ctx.Err())
		return runtimeMySQLEvent{}
	}
}

func waitRuntimeMySQL(t *testing.T, ctx context.Context, what string, condition func() bool) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		}
	}
}

// Require explicit socket-only opt-in, create a unique schema, and never touch
// an existing schema even if one of the setup statements fails.
func runtimeMySQLSchema(t *testing.T, ctx context.Context) func() *sql.DB {
	t.Helper()
	const env = "ZEROHOME_RUNTIME_TEST_MYSQL_DSN"
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skipf("set %s to run against scratch MySQL", env)
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName != "" || cfg.Net != "unix" || !filepath.IsAbs(cfg.Addr) {
		t.Fatalf("%s requires an absolute Unix socket DSN without a database", env)
	}
	return createRuntimeMySQLSchema(t, ctx, cfg)
}

func createRuntimeMySQLSchema(t *testing.T, ctx context.Context, cfg *mysql.Config) func() *sql.DB {
	t.Helper()
	open := func() *sql.DB {
		t.Helper()
		connector, err := mysql.NewConnector(cfg.Clone())
		if err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(connector)
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open()
	schema := "zerohome_runtime_test_" + rand.Text()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(cleanupCtx, "DROP DATABASE "+schema); err != nil {
			t.Errorf("drop scratch schema: %v", err)
		}
	})
	cfg.DBName = schema
	if _, err := open().ExecContext(ctx, "CREATE TABLE assignments (id BIGINT PRIMARY KEY AUTO_INCREMENT, `function` VARCHAR(32) NOT NULL,"+`
		resource_id INT NOT NULL, owner_node_id VARCHAR(64), generation BIGINT NOT NULL,
		expires_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, holder VARCHAR(64),
		motion_active BOOLEAN NOT NULL DEFAULT FALSE, transfer_node_id VARCHAR(64), transfer_expires_at BIGINT,
		UNIQUE KEY uq_assignments_function_resource (`+"`function`"+`, resource_id)) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	return open
}
