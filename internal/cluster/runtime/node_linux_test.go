package runtime

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func nodeConfig(t *testing.T, id, function string) NodeConfig {
	return NodeConfig{IdentityPath: filepath.Join(t.TempDir(), "identity"), NodeID: id,
		Advertisement:     store.ClusterNodeAdvertisement{Version: "test", Capabilities: map[string]bool{function: true}},
		HeartbeatInterval: time.Second, WriteTimeout: time.Second, ReconcileInterval: 50 * time.Millisecond, SnapshotTimeout: time.Second,
		TTL: 8 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second}
}

func TestNodeRejectsBeforeProvisioning(t *testing.T) {
	f := Factory(func(context.Context, store.ClusterLease) (func(context.Context) error, error) {
		panic("unexpected factory call")
	})
	for name, change := range map[string]func(*NodeConfig, map[string]Factory){
		"invalid node": func(c *NodeConfig, _ map[string]Factory) { c.NodeID = " bad" },
		"invalid ad": func(c *NodeConfig, _ map[string]Factory) {
			c.Advertisement.Address = "https://alice:pass@example.invalid"
		},
		"heartbeat": func(c *NodeConfig, _ map[string]Factory) { c.HeartbeatInterval = 500 * time.Millisecond },
		"timeout":   func(c *NodeConfig, _ map[string]Factory) { c.WriteTimeout = 0 },
		"snapshot":  func(c *NodeConfig, _ map[string]Factory) { c.SnapshotTimeout = 0 },
		"renew":     func(c *NodeConfig, _ map[string]Factory) { c.RenewInterval = c.TTL },
		"stop":      func(c *NodeConfig, _ map[string]Factory) { c.StopTimeout = c.TTL },
		"unsupported": func(c *NodeConfig, m map[string]Factory) {
			c.Advertisement.Capabilities["notify"] = true
			m["notify"] = f
		},
		"missing":  func(c *NodeConfig, _ map[string]Factory) { c.Advertisement.Capabilities["motion"] = true },
		"disabled": func(c *NodeConfig, _ map[string]Factory) { c.Advertisement.Capabilities["ingest"] = false },
		"nil":      func(_ *NodeConfig, m map[string]Factory) { m["ingest"] = nil },
	} {
		t.Run(name, func(t *testing.T) {
			c := nodeConfig(t, "donor", "ingest")
			m := map[string]Factory{"ingest": f}
			change(&c, m)
			if err := RunNode(t.Context(), new(sql.DB), c, m); err == nil {
				t.Fatal("accepted invalid configuration")
			}
			if _, err := os.Stat(c.IdentityPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("identity touched: %v", err)
			}
		})
	}
}

func TestNodePrivateMySQL(t *testing.T) {
	db := privateRuntimeMySQL(t)()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	exec := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255)) ENGINE=InnoDB`)
	exec("CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL) ENGINE=InnoDB")
	exec("INSERT INTO camera_assignment_locks VALUES ('ingest',0)")
	exec(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	exec(`CREATE TABLE cams (id INT PRIMARY KEY,enabled BOOLEAN,connection_resource_id INT,address VARCHAR(64))`)
	exec(`INSERT INTO cams VALUES (1,1,NULL,'local'),(2,1,NULL,'local'),(3,0,NULL,'disabled'),(4,1,1,'connected')`)
	started := make(chan store.ClusterLease, 12)
	var active [3]atomic.Bool
	factory := func(_ context.Context, l store.ClusterLease) (func(context.Context) error, error) {
		return func(ctx context.Context) error {
			if l.ResourceID < 0 || l.ResourceID > 2 || !active[l.ResourceID].CompareAndSwap(false, true) {
				return errors.New("unexpected or overlapping worker")
			}
			defer active[l.ResourceID].Store(false)
			started <- l
			<-ctx.Done()
			return ctx.Err()
		}, nil
	}
	type process struct {
		cancel context.CancelFunc
		done   chan struct{}
		err    error
	}
	launch := func(c NodeConfig, fn string, f Factory) *process {
		run, stop := context.WithCancel(ctx)
		p := &process{cancel: stop, done: make(chan struct{})}
		go func() { defer close(p.done); p.err = RunNode(run, db, c, map[string]Factory{fn: f}) }()
		t.Cleanup(func() {
			stop()
			select {
			case <-p.done:
			case <-time.After(4 * time.Second):
				t.Error("node did not exit")
			}
		})
		return p
	}
	wait := func(p *process, want error) {
		t.Helper()
		select {
		case <-p.done:
			if !errors.Is(p.err, want) {
				t.Fatalf("node exited with %v, want %v", p.err, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	next := func(p *process, node string) store.ClusterLease {
		t.Helper()
		select {
		case l := <-started:
			if l.OwnerNodeID != node || l.Holder == "" {
				t.Fatalf("unexpected start: %+v", l)
			}
			return l
		case <-p.done:
			t.Fatalf("early node exit: %v", p.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return store.ClusterLease{}
	}
	donorCfg := nodeConfig(t, "donor", "ingest")
	donor := launch(donorCfg, "ingest", factory)
	a, b := next(donor, "donor"), next(donor, "donor")
	if a.ResourceID+b.ResourceID != 3 || a.Holder != b.Holder {
		t.Fatalf("bad initial selection: %+v %+v", a, b)
	}
	if id, err := identity.Read(donorCfg.IdentityPath); err != nil || id.Pending || id.NodeID != "donor" {
		t.Fatalf("identity %+v: %v", id, err)
	}
	exec(`INSERT INTO node_capabilities VALUES ('receiver','ingest',1)`)
	receiver := launch(nodeConfig(t, "receiver", "ingest"), "ingest", factory)
	moved := next(receiver, "receiver")
	if moved.ResourceID != 2 || moved.Generation != 2 || moved.Holder == a.Holder {
		t.Fatalf("bad handoff: %+v", moved)
	}
	donor.cancel()
	receiver.cancel()
	wait(donor, context.Canceled)
	wait(receiver, context.Canceled)
	if active[1].Load() || active[2].Load() {
		t.Fatal("shutdown did not join camera workers")
	}
	exec(`DELETE FROM nodes WHERE node_id='donor'`)
	wait(launch(donorCfg, "ingest", factory), store.ErrClusterNodeMissing)
	global := nodeConfig(t, "global", "healthcheck")
	global.ReconcileInterval = time.Minute
	stopGlobal := func(p *process, lease store.ClusterLease) {
		t.Helper()
		p.cancel()
		wait(p, context.Canceled)
		var released bool
		err := db.QueryRowContext(ctx, "SELECT owner_node_id IS NULL AND holder IS NULL AND expires_at=0 AND generation=? FROM assignments WHERE `function`='healthcheck' AND resource_id=0", lease.Generation).Scan(&released)
		if err != nil || !released || active[0].Load() {
			t.Fatalf("global shutdown generation %d: released=%v active=%v err=%v", lease.Generation, released, active[0].Load(), err)
		}
	}
	first := launch(global, "healthcheck", factory)
	old := next(first, "global")
	stopGlobal(first, old)

	// Reuse the registered identity. A changed version proves re-registration
	// even when both starts fall in the same Unix second.
	global.Advertisement.Version = "restarted"
	restarted := launch(global, "healthcheck", factory)
	fresh := next(restarted, "global")
	if fresh.Holder == old.Holder || fresh.Generation != old.Generation+1 {
		t.Fatalf("bad restart: old=%+v fresh=%+v", old, fresh)
	}
	if id, err := identity.Read(global.IdentityPath); err != nil || id.Pending || id.NodeID != global.NodeID {
		t.Fatalf("restarted identity %+v: %v", id, err)
	}
	repo := store.ClusterLeaseDBClock{Store: store.Store{DB: db}}
	// Also isolate the generation check from the process holder check.
	stale := fresh
	stale.Generation = old.Generation
	for _, token := range []store.ClusterLease{old, stale} {
		if renewed, err := repo.RenewClusterLease(ctx, token, 60, nil); err != nil || renewed != nil {
			t.Fatalf("stale renewal %+v: %+v %v", token, renewed, err)
		}
		if released, err := repo.ReleaseClusterLease(ctx, token); err != nil || released {
			t.Fatalf("stale release %+v: %v %v", token, released, err)
		}
	}
	var version string
	err := db.QueryRowContext(ctx, "SELECT n.version FROM nodes n JOIN assignments a ON a.owner_node_id=n.node_id "+
		"WHERE n.node_id=? AND a.`function`='healthcheck' AND a.resource_id=0 AND a.holder=? AND a.generation=? AND a.expires_at>UNIX_TIMESTAMP()",
		global.NodeID, fresh.Holder, fresh.Generation).Scan(&version)
	if err != nil || version != global.Advertisement.Version || !active[0].Load() {
		t.Fatalf("restarted lease not live: version=%q active=%v err=%v", version, active[0].Load(), err)
	}
	stopGlobal(restarted, fresh)

	p := launch(global, "healthcheck", factory)
	next(p, "global")
	exec(`DELETE FROM nodes WHERE node_id='global'`)
	wait(p, store.ErrClusterNodeMissing)
	if active[0].Load() {
		t.Fatal("heartbeat failure did not join task")
	}
	lostCfg := nodeConfig(t, "lost", "healthcheck")
	lostCfg.ReconcileInterval = time.Minute
	lost := launch(lostCfg, "healthcheck", factory)
	next(lost, "lost")
	exec(`UPDATE assignments SET holder='replacement',generation=generation+1 WHERE resource_id=0`)
	wait(lost, worker.ErrLeaseLost)
	var holder string
	if err := db.QueryRowContext(ctx, "SELECT holder FROM assignments WHERE resource_id=0").Scan(&holder); err != nil || holder != "replacement" || active[0].Load() {
		t.Fatalf("lost token affected replacement: %q %v", holder, err)
	}
	failure := errors.New("synthetic task failure")
	failed := launch(nodeConfig(t, "failed", "switch_sync"), "switch_sync", func(context.Context, store.ClusterLease) (func(context.Context) error, error) {
		return func(context.Context) error { return failure }, nil
	})
	wait(failed, failure)
	if err := db.QueryRowContext(ctx, "SELECT holder FROM assignments WHERE owner_node_id='failed'").Scan(&holder); err != nil || holder == "" {
		t.Fatalf("failed task released early: %v", err)
	}
}

func TestNodeTaskSupervision(t *testing.T) {
	for _, unexpected := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		node, stop := context.WithCancelCause(ctx)
		work, fence := context.WithCancel(node)
		started := make(chan struct{})
		h := TaskHooks(func(context.Context, store.ClusterLease) (func(context.Context) error, error) {
			return func(ctx context.Context) error {
				close(started)
				if unexpected {
					return nil
				}
				<-ctx.Done()
				return ctx.Err()
			}, nil
		}, stop)
		l := store.ClusterLease{Function: "healthcheck"}
		if err := h.Start(work, l); err != nil {
			t.Fatal(err)
		}
		<-started
		if unexpected {
			<-node.Done()
			if ctx.Err() != nil || context.Cause(node) == context.Canceled {
				t.Fatal("unexpected task exit not supervised")
			}
		}
		fence()
		if err := h.Stop(ctx, l); (err != nil) != unexpected {
			t.Fatalf("unexpected=%v, stop=%v", unexpected, err)
		}
		stop(nil)
		cancel()
	}
}
