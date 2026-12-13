package runtime

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// ZEROHOME_RUNTIME_TEST_MYSQLD=/usr/sbin/mysqld go test ./internal/cluster/runtime -run '^TestRuntimePrivateMySQLHandoff$' -count=1
// As in internal/store/private_mysql_test.go, never accept a DSN or an existing server.
func privateRuntimeMySQL(t *testing.T) func() *sql.DB {
	t.Helper()
	binary := os.Getenv("ZEROHOME_RUNTIME_TEST_MYSQLD")
	if binary == "" {
		t.Skip("set ZEROHOME_RUNTIME_TEST_MYSQLD to the absolute path of a local MySQL 8 server")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected an absolute mysqld path")
	}
	dir := t.TempDir()
	socket, data := filepath.Join(dir, "s"), filepath.Join(dir, "data")
	args := []string{"--no-defaults", "--skip-networking", "--mysqlx=OFF", "--skip-log-bin", "--secure-file-priv=NULL",
		"--datadir=" + data, "--tmpdir=" + dir, "--socket=" + socket, "--pid-file=" + filepath.Join(dir, "mysql.pid")}
	if os.Geteuid() == 0 {
		args = append(args, "--user=root")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	init := exec.CommandContext(ctx, binary, append(args, "--initialize-insecure")...)
	init.Dir = dir
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initialize mysqld: %v\n%s", err, output)
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Stderr = dir, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var exitErr error
	go func() { exitErr = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if exitErr != nil {
				t.Errorf("mysqld: %v", exitErr)
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("mysqld shutdown timed out")
		}
	})
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	connector, err := mysql.NewConnector(cfg.Clone())
	if err != nil {
		t.Fatal(err)
	}
	admin := sql.OpenDB(connector)
	defer admin.Close()
	for admin.PingContext(ctx) != nil {
		select {
		case <-done:
			t.Fatalf("mysqld exited during startup: %v", exitErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	var isolated bool
	if err := admin.QueryRowContext(ctx, `SELECT @@skip_networking AND @@socket = ? AND @@datadir = ?`, socket, data+"/").Scan(&isolated); err != nil || !isolated {
		t.Fatalf("cannot verify private server: %v", err)
	}
	return createRuntimeMySQLSchema(t, ctx, cfg)
}

// Observe completed DB operations, never supply decisions for either runtime.
type handoffMySQLRepo struct {
	store.ClusterLeaseDBClock
	refused, blocked, released atomic.Int64
	acquireGate                <-chan struct{}
}

func (r *handoffMySQLRepo) TryAcquireCameraLease(ctx context.Context, function string, id int64, node, holder string, ttl, heartbeat int64) (*store.ClusterLease, error) {
	// Hold the receiver's first attempt until the donor is inside Stop.
	if id == runtimeMySQLCamera && r.acquireGate != nil {
		select {
		case <-r.acquireGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	lease, err := r.ClusterLeaseDBClock.TryAcquireCameraLease(ctx, function, id, node, holder, ttl, heartbeat)
	if id == runtimeMySQLCamera && lease == nil && err == nil {
		r.refused.Add(1)
	}
	return lease, err
}

func (r *handoffMySQLRepo) CheckCameraDrain(ctx context.Context, h store.CameraHandoff, heartbeat int64) (bool, error) {
	ok, err := r.ClusterLeaseDBClock.CheckCameraDrain(ctx, h, heartbeat)
	if !ok && err == nil {
		r.blocked.Add(1)
	}
	return ok, err
}

func (r *handoffMySQLRepo) ReleaseCameraHandoff(ctx context.Context, h store.CameraHandoff, heartbeat int64) (bool, error) {
	ok, err := r.ClusterLeaseDBClock.ReleaseCameraHandoff(ctx, h, heartbeat)
	if ok && err == nil {
		r.released.Add(1)
	}
	return ok, err
}

func TestRuntimePrivateMySQLHandoff(t *testing.T) {
	open := privateRuntimeMySQL(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	db := open()
	execSQL := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	execSQL("CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL) ENGINE=InnoDB")
	execSQL("INSERT INTO camera_assignment_locks VALUES ('ingest',0)")
	execSQL(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON) ENGINE=InnoDB`)
	execSQL(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	execSQL(`INSERT INTO nodes VALUES ('donor', UNIX_TIMESTAMP()-120, UNIX_TIMESTAMP(), JSON_OBJECT('ingest', TRUE)), ('receiver', UNIX_TIMESTAMP()-120, UNIX_TIMESTAMP(), JSON_OBJECT('ingest', TRUE))`)
	stale := func() { execSQL(`UPDATE nodes SET heartbeat_at=UNIX_TIMESTAMP()-61 WHERE node_id='receiver'`) }
	fresh := func() { execSQL(`UPDATE nodes SET heartbeat_at=UNIX_TIMESTAMP() WHERE node_id='receiver'`) }

	// Both nodes always want both cameras. Only the larger ID should move.
	stable := newRuntimeMySQLProbe(runtimeMySQLCamera-1, 0)
	moving := newRuntimeMySQLProbe(runtimeMySQLCamera, 1)
	finish := sync.OnceFunc(func() { close(moving.drain) })
	probes := map[int64]*runtimeMySQLProbe{stable.camera: stable, moving.camera: moving}
	hooks := worker.Hooks{
		Start: func(ctx context.Context, l store.ClusterLease) error {
			return probes[l.ResourceID].hooks().Start(ctx, l)
		},
		Stop: func(ctx context.Context, l store.ClusterLease) error {
			return probes[l.ResourceID].hooks().Stop(ctx, l)
		},
	}
	// Park each Run at its next snapshot between passes. This gates only the
	// control plane; dispatched acquisitions and worker lifecycles run freely.
	type node struct {
		runtimeMySQLNode
		observations *handoffMySQLRepo
		step         func()
	}
	launch := func(id string, gate <-chan struct{}) *node {
		t.Helper()
		n := &node{observations: &handoffMySQLRepo{ClusterLeaseDBClock: store.ClusterLeaseDBClock{Store: store.Store{DB: open()}}}}
		n.observations.acquireGate = gate
		n.done = make(chan struct{})
		permit := make(chan struct{})
		ready := make(chan struct{}, 1)
		snapshot := func(op context.Context) (Snapshot, error) {
			ready <- struct{}{}
			select {
			case <-op.Done():
				return Snapshot{}, op.Err()
			case <-permit:
				return Snapshot{Enabled: map[string]bool{"ingest": true}, CameraIDs: map[string][]int64{"ingest": {stable.camera, moving.camera}}}, nil
			}
		}
		rt, err := New(n.observations, Config{
			Worker:   worker.Config{NodeID: id, Holder: id + "-process", TTL: 60 * time.Second, RenewInterval: 15 * time.Second, StopTimeout: 10 * time.Second},
			Interval: time.Millisecond, SnapshotTimeout: 30 * time.Second, HandoffHeartbeatInterval: 30 * time.Second,
			OnError: func(err error) { n.errors = append(n.errors, err) },
		}, snapshot, map[string]worker.Hooks{"ingest": hooks})
		if err != nil {
			t.Fatal(err)
		}
		runCtx, stop := context.WithCancel(ctx)
		n.cancel = stop
		go func() { n.runErr = rt.Run(runCtx); close(n.done) }()
		t.Cleanup(func() {
			finish()
			stop()
			select {
			case <-n.done:
			case <-time.After(12 * time.Second):
				t.Errorf("%s did not exit", id)
			}
		})
		await := func() {
			select {
			case <-ready:
			case <-ctx.Done():
				t.Fatalf("%s snapshot: %v", id, ctx.Err())
			}
		}
		await()
		n.step = func() {
			select {
			case permit <- struct{}{}:
			case <-ctx.Done():
				t.Fatalf("%s pass: %v", id, ctx.Err())
			}
			await()
		}
		return n
	}
	// Retry until a new completed attempt: a previous asynchronous job may
	// still be joining at the start of any individual pass.
	refused := func(n *node) {
		before := n.observations.refused.Load()
		for n.observations.refused.Load() == before {
			n.step()
		}
	}
	check := func(id int64, owner string, generation int64, receiver string) {
		t.Helper()
		var ok bool
		holder := ""
		if owner != "" {
			holder = owner + "-process"
		}
		err := db.QueryRowContext(ctx, `SELECT COALESCE(owner_node_id,'')=? AND COALESCE(holder,'')=? AND generation=?
		AND IF(owner_node_id IS NULL, expires_at=0, expires_at>UNIX_TIMESTAMP()) AND COALESCE(transfer_node_id,'')=?
		AND IF(transfer_node_id IS NULL, transfer_expires_at IS NULL, transfer_expires_at>UNIX_TIMESTAMP()) FROM assignments WHERE resource_id=?`, owner, holder, generation, receiver, id).Scan(&ok)
		if err != nil || !ok {
			t.Fatalf("camera %d: want owner %q generation %d reservation %q: %v", id, owner, generation, receiver, err)
		}
	}
	donor := launch("donor", nil)
	donor.step()
	first := moving.next(t, ctx, "start", 1).lease
	kept := stable.next(t, ctx, "start", 1).lease
	gate := make(chan struct{})
	receiver := launch("receiver", gate)
	receiver.step()
	check(moving.camera, "donor", 1, "receiver")
	stale()
	for donor.observations.blocked.Load() == 0 {
		donor.step()
	}
	if len(moving.events) != 0 {
		t.Fatal("donor drained for stale receiver")
	}
	fresh()
	donor.step()
	if moving.next(t, ctx, "drain", 1).lease != first {
		t.Fatal("wrong drain token")
	}
	close(gate)
	waitRuntimeMySQL(t, ctx, "receiver refused during Stop", func() bool { return receiver.observations.refused.Load() == 1 })
	check(moving.camera, "donor", 1, "receiver")
	finish()
	if moving.next(t, ctx, "stop", 1).lease != first {
		t.Fatal("wrong stop token")
	}
	waitRuntimeMySQL(t, ctx, "fenced release", func() bool { return donor.observations.released.Load() == 1 })
	refused(donor)
	check(moving.camera, "", 1, "receiver")
	stale()
	refused(receiver)
	check(moving.camera, "", 1, "receiver")
	fresh()
	for len(moving.events) == 0 {
		receiver.step()
	}
	second := moving.next(t, ctx, "start", 2).lease
	if second.OwnerNodeID != "receiver" || second.Holder != "receiver-process" {
		t.Fatalf("wrong successor: %+v", second)
	}
	for range 3 {
		donor.step()
		receiver.step()
	}
	check(stable.camera, "donor", 1, "")
	check(moving.camera, "receiver", 2, "")
	donor.cancel()
	receiver.cancel()
	donor.join(t, ctx)
	receiver.join(t, ctx)
	for _, n := range []*node{donor, receiver} {
		for _, err := range n.errors {
			// Shutdown can interrupt a losing acquisition on the other camera.
			if !errors.Is(err, context.Canceled) {
				t.Errorf("unexpected runtime error: %v", err)
			}
		}
	}
	if stable.next(t, ctx, "stop", 1).lease != kept || moving.next(t, ctx, "stop", 2).lease != second {
		t.Fatal("wrong shutdown tokens")
	}
	check(stable.camera, "", 1, "")
	check(moving.camera, "", 2, "")
	for id, p := range probes {
		if p.active != 0 || p.peak != 1 || len(p.events) != 0 {
			t.Errorf("camera %d: active=%d peak=%d extra events=%d", id, p.active, p.peak, len(p.events))
		}
	}
}
