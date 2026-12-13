//go:build linux && staging_cluster

package staging

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	clusterChildSchema = "ZEROHOME_CLUSTER_STAGING_SUBPROCESS_SCHEMA"
	clusterChildNode   = "ZEROHOME_CLUSTER_STAGING_SUBPROCESS_NODE"
	clusterNodeA       = "subprocess-a"
	clusterNodeB       = "subprocess-b"
)

// Run with ZEROHOME_CLUSTER_STAGING_TEST_MYSQL_DSN set to the existing
// disposable Unix-socket fixture, e.g. go test -tags staging_cluster
// ./internal/cluster/staging -run '^TestCoordinatorMySQLSubprocessFailover$' -count=1.
func TestCoordinatorMySQLSubprocessFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	db := fixtureDB(t, ctx)
	var schema string
	if err := db.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// Record every token change (not renewals), so polling cannot miss a brief
	// release or mistake a subsequent renewal for the time of takeover.
	execFixture(t, ctx, db, `CREATE TABLE lease_changes (
		seq BIGINT PRIMARY KEY AUTO_INCREMENT, owner_node_id VARCHAR(64), holder VARCHAR(64),
		generation BIGINT NOT NULL, changed_at BIGINT NOT NULL, previous_expiry BIGINT NOT NULL
	) ENGINE=InnoDB`)
	execFixture(t, ctx, db, `CREATE TRIGGER record_lease_change AFTER UPDATE ON assignments FOR EACH ROW
		INSERT INTO lease_changes (owner_node_id, holder, generation, changed_at, previous_expiry)
		SELECT NEW.owner_node_id, NEW.holder, NEW.generation, NEW.updated_at, OLD.expires_at
		WHERE NOT (OLD.owner_node_id <=> NEW.owner_node_id AND OLD.holder <=> NEW.holder
		           AND OLD.generation = NEW.generation)`)

	dir := t.TempDir()
	children := map[string]*clusterSubprocess{
		clusterNodeA: startClusterSubprocess(t, dir, schema, clusterNodeA),
		clusterNodeB: startClusterSubprocess(t, dir, schema, clusterNodeB),
	}
	readLease := func() (l clusterLeaseSnapshot) {
		t.Helper()
		err := db.QueryRowContext(ctx, "SELECT owner_node_id, holder, generation, expires_at, UNIX_TIMESTAMP()"+
			" FROM assignments WHERE `function` = ? AND resource_id = 0", syntheticFunction).
			Scan(&l.owner, &l.holder, &l.generation, &l.expiry, &l.now)
		if err != nil && err != sql.ErrNoRows {
			t.Fatal(err)
		}
		return l
	}
	readNode := func(node string) (start, heartbeat int64) {
		t.Helper()
		var marker, capabilities, version string
		err := db.QueryRowContext(ctx, `SELECT started_at, heartbeat_at,
			JSON_UNQUOTE(JSON_EXTRACT(configuration, '$.identity_id')), capabilities, version
			FROM nodes WHERE node_id = ?`, node).Scan(&start, &heartbeat, &marker, &capabilities, &version)
		if err == sql.ErrNoRows {
			return 0, 0
		}
		if err != nil {
			t.Fatal(err)
		}
		if start <= 0 || heartbeat < start || marker != node || capabilities != "{}" || version != "staging-cluster" {
			t.Fatalf("invalid registration for %s: start=%d heartbeat=%d marker=%q capabilities=%s version=%q",
				node, start, heartbeat, marker, capabilities, version)
		}
		return start, heartbeat
	}
	readWork := func(node string) (lease store.ClusterLease, ok bool) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, node+".work"))
		if errors.Is(err, os.ErrNotExist) {
			return lease, false
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &lease); err != nil {
			t.Fatal(err)
		}
		return lease, true
	}

	starts, heartbeats := map[string]int64{}, map[string]int64{}
	var original clusterLeaseSnapshot
	var firstWork store.ClusterLease
	waitFor(t, ctx, "both subprocesses to register and one to start work", func() bool {
		for node, child := range children {
			child.requireRunning(t)
			starts[node], heartbeats[node] = readNode(node)
		}
		original = readLease()
		if starts[clusterNodeA] == 0 || starts[clusterNodeB] == 0 || !original.owner.Valid {
			return false
		}
		var ok bool
		firstWork, ok = readWork(original.owner.String)
		return ok
	})
	owner := original.owner.String
	if original.generation != 1 || children[owner] == nil || !original.matches(firstWork) {
		t.Fatalf("first lease and local work disagree: %+v vs %+v", original, firstWork)
	}
	standby := clusterNodeA
	if owner == standby {
		standby = clusterNodeB
	}
	for node := range children {
		id, err := identity.Read(filepath.Join(dir, node+".identity"))
		if err != nil || id.NodeID != node || !id.Pending {
			t.Fatalf("disposable identity for %s: %+v, %v", node, id, err)
		}
	}
	waitFor(t, ctx, "heartbeats on both nodes and an owner renewal without standby work", func() bool {
		advanced := true
		for node, child := range children {
			child.requireRunning(t)
			start, heartbeat := readNode(node)
			if start != starts[node] {
				t.Fatalf("heartbeat changed the start time for %s", node)
			}
			advanced = advanced && heartbeat > heartbeats[node]
		}
		if _, ok := readWork(standby); ok {
			t.Fatal("standby started duplicate synthetic work")
		}
		current := readLease()
		if !current.matches(firstWork) {
			t.Fatalf("lease changed while both nodes were running: %+v", current)
		}
		return advanced && current.expiry > original.expiry
	})

	// SIGTERM is deliberately not trapped in the test child. Verify signal
	// death and leave the lease untouched; the survivor must wait for MySQL time.
	crash := children[owner]
	crash.send(t, syscall.SIGTERM)
	crash.join(t, ctx)
	var exit *exec.ExitError
	if !errors.As(crash.err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
		t.Fatalf("owner did not die from SIGTERM: %v\n%s", crash.err, &crash.output)
	}
	crashed := readLease()
	if !crashed.matches(firstWork) || crashed.expiry <= crashed.now {
		t.Fatalf("crashed owner did not leave its live lease behind: %+v", crashed)
	}
	_, deadHeartbeat := readNode(owner)
	var secondWork store.ClusterLease
	waitFor(t, ctx, "standby work after natural expiry", func() bool {
		children[standby].requireRunning(t)
		work, ok := readWork(standby)
		current := readLease()
		if !ok {
			return false
		}
		if current.owner.String != standby || current.generation != original.generation+1 ||
			current.holder == original.holder || !current.matches(work) {
			t.Fatalf("replacement lease and local work disagree: %+v vs %+v", current, work)
		}
		secondWork = work
		return true
	})
	if _, heartbeat := readNode(owner); heartbeat != deadHeartbeat {
		t.Fatalf("crashed node heartbeat changed: %d -> %d", deadHeartbeat, heartbeat)
	}

	// Exercise ordinary shutdown on the survivor, unlike the owner's crash.
	survivor := children[standby]
	survivor.send(t, os.Interrupt)
	survivor.join(t, ctx)
	if survivor.err != nil {
		t.Fatalf("survivor did not shut down cleanly: %v\n%s", survivor.err, &survivor.output)
	}
	if cleared := readLease(); cleared.owner.Valid || cleared.holder.Valid || cleared.expiry != 0 || cleared.generation != secondWork.Generation {
		t.Fatalf("survivor did not release its lease: %+v", cleared)
	}
	var changes, naturalTransfers, releases int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*),
		COUNT(CASE WHEN owner_node_id = ? AND holder = ? AND generation = ?
			AND previous_expiry = ? AND changed_at >= previous_expiry THEN 1 END),
		COUNT(CASE WHEN owner_node_id IS NULL AND holder IS NULL AND generation = ? THEN 1 END)
		FROM lease_changes`, standby, secondWork.Holder, secondWork.Generation, crashed.expiry, secondWork.Generation).
		Scan(&changes, &naturalTransfers, &releases); err != nil {
		t.Fatal(err)
	}
	if changes != 2 || naturalTransfers != 1 || releases != 1 {
		t.Fatalf("expected only an expiry-driven transfer and a final release; changes=%d transfers=%d releases=%d",
			changes, naturalTransfers, releases)
	}
}

type clusterLeaseSnapshot struct {
	owner, holder           sql.NullString
	generation, expiry, now int64
}

func (l clusterLeaseSnapshot) matches(work store.ClusterLease) bool {
	return work.Function == syntheticFunction && work.ResourceID == 0 && l.owner.Valid && l.holder.Valid &&
		work.OwnerNodeID == l.owner.String && work.Holder != "" && work.Holder == l.holder.String &&
		work.Generation == l.generation && work.ExpiresAt <= l.expiry
}

type clusterSubprocess struct {
	cmd    *exec.Cmd
	output bytes.Buffer
	done   chan struct{}
	err    error // Read only after done closes.
}

func startClusterSubprocess(t *testing.T, dir, schema, node string) *clusterSubprocess {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	p := &clusterSubprocess{
		cmd:  exec.Command(binary, "-test.run=^TestCoordinatorMySQLSubprocessChild$", "-test.timeout=40s"),
		done: make(chan struct{}),
	}
	p.cmd.Dir = dir
	p.cmd.Env = append(p.cmd.Environ(), clusterChildSchema+"="+schema, clusterChildNode+"="+node)
	p.cmd.Stdout, p.cmd.Stderr = &p.output, &p.output
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", node, err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	// Registered after the schema and temp-dir cleanups: reap before either is removed.
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Errorf("kill %s: %v", node, err)
			}
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			p.join(t, cleanupCtx)
		}
		if t.Failed() && p.output.Len() != 0 {
			t.Logf("%s (PID %d) output:\n%s", node, p.cmd.Process.Pid, &p.output)
		}
	})
	return p
}

func (p *clusterSubprocess) requireRunning(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		t.Fatalf("PID %d exited unexpectedly: %v\n%s", p.cmd.Process.Pid, p.err, &p.output)
	default:
	}
}

func (p *clusterSubprocess) send(t *testing.T, sig os.Signal) {
	t.Helper()
	if err := p.cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal %s to PID %d: %v", sig, p.cmd.Process.Pid, err)
	}
}

func (p *clusterSubprocess) join(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-p.done:
	case <-ctx.Done():
		t.Fatalf("wait for PID %d: %v", p.cmd.Process.Pid, ctx.Err())
	}
}

func TestCoordinatorMySQLSubprocessChild(t *testing.T) {
	schema := os.Getenv(clusterChildSchema)
	if schema == "" {
		t.Skip("subprocess helper")
	}
	node := os.Getenv(clusterChildNode)
	parsed, err := mysql.ParseDSN(os.Getenv("ZEROHOME_CLUSTER_STAGING_TEST_MYSQL_DSN"))
	if err != nil || parsed.DBName != "" || parsed.Net != "unix" || !filepath.IsAbs(parsed.Addr) ||
		!regexp.MustCompile(`^zerohome_cluster_staging_[A-Z2-7]{26,}$`).MatchString(schema) ||
		(node != clusterNodeA && node != clusterNodeB) {
		t.Fatal("subprocess requires a disposable coordinator fixture and a fixture node")
	}
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd, cfg.DBName = parsed.Net, parsed.Addr, parsed.User, parsed.Passwd, schema
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(db, Config{IdentityPath: filepath.Join(dir, node+".identity"), RequestedNodeID: node})
	if err != nil {
		t.Fatal(err)
	}
	// This observable synthetic workload holds a process-scoped lock. It does
	// not gate the coordinator: seeing an ActiveLease while the peer holds the
	// lock is a test failure, not a delayed start. The kernel drops it on death.
	lock, err := os.OpenFile("synthetic-work.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var work store.ClusterLease
	for {
		select {
		case err := <-done:
			if ctx.Err() != context.Canceled || err != context.Canceled || work.Holder == "" {
				t.Fatalf("unexpected coordinator exit: run=%v context=%v worked=%t", err, ctx.Err(), work.Holder != "")
			}
			if _, active := c.ActiveLease(); active {
				t.Fatal("synthetic work still active after coordinator joined")
			}
			return
		case <-tick.C:
			if ctx.Err() != nil {
				continue
			}
			lease, active := c.ActiveLease()
			if work.Holder != "" {
				if (!active || lease != work) && ctx.Err() == nil {
					t.Fatal("active synthetic token disappeared or changed before shutdown")
				}
				continue
			}
			if active {
				if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
					t.Fatalf("acquire synthetic work lock (overlap if already held): %v", err)
				}
				if err := publishClusterWork(node, lease); err != nil {
					t.Fatal(err)
				}
				work = lease
			}
		}
	}
}

func publishClusterWork(node string, lease store.ClusterLease) error {
	data, err := json.Marshal(lease)
	if err != nil {
		return err
	}
	if err := os.WriteFile(node+".work.tmp", data, 0600); err != nil {
		return err
	}
	if err := os.Rename(node+".work.tmp", node+".work"); err != nil {
		return fmt.Errorf("publish synthetic acquisition: %w", err)
	}
	return nil
}
