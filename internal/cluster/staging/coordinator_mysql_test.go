//go:build linux && staging_cluster

package staging

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestCoordinatorMySQL(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"shutdown", context.Canceled},
		{"missing heartbeat row", store.ErrClusterNodeMissing},
		{"lost lease", worker.ErrLeaseLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			db := fixtureDB(t, ctx)
			path := filepath.Join(t.TempDir(), "node-id")
			c, err := New(db, Config{IdentityPath: path, RequestedNodeID: "fixture-node"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("New should not provision identity: %v", err)
			}
			runCtx, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			var runErr error
			go func() {
				defer close(done)
				runErr = c.Run(runCtx)
			}()
			t.Cleanup(func() {
				stop()
				select {
				case <-done:
				case <-time.After(4 * time.Second):
					t.Error("coordinator did not join during cleanup")
				}
			})

			var lease store.ClusterLease
			waitFor(t, ctx, "synthetic worker startup", func() (active bool) {
				lease, active = c.ActiveLease()
				return
			})
			id, err := identity.Read(path)
			if err != nil || id.NodeID != "fixture-node" || !id.Pending {
				t.Fatalf("disposable identity: %+v, %v", id, err)
			}
			const node = " FROM nodes WHERE node_id = 'fixture-node'"
			const assignment = " FROM assignments WHERE `function` = 'healthcheck' AND resource_id = 0"
			var started, heartbeat int64
			var marker, capabilities, version string
			if err := db.QueryRowContext(ctx, `SELECT started_at, heartbeat_at, JSON_UNQUOTE(JSON_EXTRACT(configuration, '$.identity_id')), capabilities, version`+node).
				Scan(&started, &heartbeat, &marker, &capabilities, &version); err != nil {
				t.Fatal(err)
			}
			if started <= 0 || marker != id.NodeID || capabilities != "{}" || version != "staging-cluster" {
				t.Fatalf("unexpected registration: start=%d marker=%q capabilities=%s version=%q", started, marker, capabilities, version)
			}
			var owner, holder sql.NullString
			var generation, expires int64
			readAssignment := func() {
				t.Helper()
				if err := db.QueryRowContext(ctx, "SELECT owner_node_id, holder, generation, expires_at"+assignment).
					Scan(&owner, &holder, &generation, &expires); err != nil {
					t.Fatal(err)
				}
			}
			readAssignment()
			if owner.String != id.NodeID || lease.OwnerNodeID != id.NodeID || !holder.Valid || holder.String == "" || holder.String != lease.Holder ||
				lease.Function != syntheticFunction || lease.ResourceID != 0 || generation != 1 || generation != lease.Generation || expires < lease.ExpiresAt {
				t.Fatal("persisted lease does not match the synthetic worker acquisition")
			}
			initialHeartbeat := heartbeat
			waitFor(t, ctx, "persisted heartbeat and lease renewal", func() bool {
				var currentStart int64
				if err := db.QueryRowContext(ctx, "SELECT started_at, heartbeat_at"+node).Scan(&currentStart, &heartbeat); err != nil {
					t.Fatal(err)
				}
				if currentStart != started {
					t.Fatal("heartbeat rewrote the registration start time")
				}
				readAssignment()
				return heartbeat > initialHeartbeat && expires > lease.ExpiresAt
			})

			switch tc.want {
			case context.Canceled:
				stop()
			case store.ErrClusterNodeMissing:
				execFixture(t, ctx, db, "DELETE"+node)
			case worker.ErrLeaseLost:
				execFixture(t, ctx, db, "UPDATE assignments SET holder = 'replacement', generation = 2 WHERE `function` = 'healthcheck' AND resource_id = 0")
			}
			select {
			case <-done:
				if !errors.Is(runErr, tc.want) || (tc.want == context.Canceled && runErr != context.Canceled) {
					t.Fatalf("Run returned %v, want %v", runErr, tc.want)
				}
			case <-ctx.Done():
				t.Fatal("coordinator did not stop")
			}
			if _, active := c.ActiveLease(); active {
				t.Fatal("synthetic worker still active after join")
			}
			readAssignment()
			if tc.want == worker.ErrLeaseLost {
				if holder.String != "replacement" || generation != 2 || expires == 0 {
					t.Fatal("lease loss overwrote the replacement token")
				}
			} else if owner.Valid || holder.Valid || generation != 1 || expires != 0 {
				t.Fatal("synthetic lease was not released on shutdown")
			}
		})
	}
}

func TestCoordinatorCanceledBeforeStart(t *testing.T) {
	// No connection is opened; a pre-canceled Run must not even provision.
	db := sql.OpenDB(nil)
	defer db.Close()
	path := filepath.Join(t.TempDir(), "node-id")
	c, err := New(db, Config{IdentityPath: path})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Run(ctx); err != context.Canceled {
		t.Fatalf("Run: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled Run should not provision identity: %v", err)
	}
	if err := c.Run(t.Context()); err == nil {
		t.Fatal("Run accepted a second invocation")
	}
}

func waitFor(t *testing.T, ctx context.Context, what string, ok func() bool) {
	t.Helper()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for !ok() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", what, ctx.Err())
		case <-tick.C:
		}
	}
}

// Only use a fresh, disposable MySQL server. The test creates a unique schema
// over a private Unix socket, never selects an existing one, and drops its own.
func fixtureDB(t *testing.T, ctx context.Context) *sql.DB {
	t.Helper()
	const env = "ZEROHOME_CLUSTER_STAGING_TEST_MYSQL_DSN"
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skipf("set %s to test on disposable MySQL", env)
	}
	parsed, err := mysql.ParseDSN(dsn)
	if err != nil || parsed.DBName != "" || parsed.Net != "unix" || !filepath.IsAbs(parsed.Addr) {
		t.Fatalf("%s requires a disposable absolute Unix socket DSN without a database", env)
	}
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr, cfg.User, cfg.Passwd = parsed.Net, parsed.Addr, parsed.User, parsed.Passwd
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
	schema := "zerohome_cluster_staging_" + rand.Text()
	execFixture(t, ctx, admin, "CREATE DATABASE "+schema)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP DATABASE "+schema); err != nil {
			t.Errorf("drop scratch schema: %v", err)
		}
	})
	cfg.DBName = schema
	db := open()
	execFixture(t, ctx, db, `CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY,
		started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON NOT NULL,
		configuration JSON NOT NULL, address VARCHAR(255), version VARCHAR(64) NOT NULL) ENGINE=InnoDB`)
	execFixture(t, ctx, db, "CREATE TABLE assignments (id BIGINT PRIMARY KEY AUTO_INCREMENT, `function` VARCHAR(32) NOT NULL,"+`
		resource_id INT NOT NULL, owner_node_id VARCHAR(64), generation BIGINT NOT NULL,
		expires_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, holder VARCHAR(64),
		motion_active BOOLEAN NOT NULL DEFAULT FALSE, transfer_node_id VARCHAR(64), transfer_expires_at BIGINT,
		UNIQUE KEY uq_assignments_function_resource (`+"`function`"+`, resource_id)) ENGINE=InnoDB`)
	return db
}

func execFixture(t *testing.T, ctx context.Context, db *sql.DB, stmt string) {
	t.Helper()
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		t.Fatal(err)
	}
}
