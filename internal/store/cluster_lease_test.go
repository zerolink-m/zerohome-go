package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestClusterLeaseValidation(t *testing.T) {
	ctx := context.Background()
	s := Store{}
	for _, tc := range []struct {
		function, holder   string
		resource, ttl, now int64
	}{
		{"motion", "", 1, 10, 100},
		{"motion", "p", 1, 0, 100},
		{"motion", "p", 1, 10, math.MaxInt64},
		{"motion", "p", math.MaxInt32 + 1, 10, 100},
		{strings.Repeat("é", 33), "p", 1, 10, 100},
		{"motion", "\xff", 1, 10, 100},
	} {
		if _, err := s.TryAcquireClusterLease(ctx, tc.function, tc.resource, "node", tc.holder, tc.ttl, tc.now); !errors.Is(err, ErrInvalidClusterLease) {
			t.Errorf("invalid acquire (%+v): %v", tc, err)
		}
	}
	if _, err := s.TryAcquireClusterLease(ctx, "motion", 0, "node", "p", 10, 100); !errors.Is(err, ErrNoDB) {
		t.Fatalf("acquire without DB: %v", err)
	}
	lease := ClusterLease{Function: "motion", OwnerNodeID: "node", Holder: "p"}
	if _, err := s.RenewClusterLease(ctx, lease, 10, 100, nil); !errors.Is(err, ErrInvalidClusterLease) {
		t.Fatalf("renew without generation: %v", err)
	}
	lease.Generation, lease.Holder = 1, ""
	if _, err := s.ReleaseClusterLease(ctx, lease, nil); !errors.Is(err, ErrInvalidClusterLease) {
		t.Fatalf("release without holder: %v", err)
	}
}

// The opt-in DSN must point to a disposable local MySQL server over a Unix
// socket, with no selected database. This test creates and drops its own schema.
func TestClusterLeaseMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_LEASE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_LEASE_TEST_MYSQL_DSN to run against scratch MySQL")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName != "" || cfg.Net != "unix" || !filepath.IsAbs(cfg.Addr) {
		t.Fatal("lease test requires an absolute Unix socket DSN without a database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_lease_test_" + hex.EncodeToString(nonce[:])
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema+` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+schema); err != nil {
			t.Errorf("drop scratch schema: %v", err)
		}
	}()
	cfg.DBName = schema
	cfg.ClientFoundRows = false
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(12)
	if _, err := db.ExecContext(ctx, "CREATE TABLE assignments (id BIGINT PRIMARY KEY AUTO_INCREMENT, `function` VARCHAR(32) NOT NULL,"+`
		resource_id INT NOT NULL DEFAULT 0, owner_node_id VARCHAR(64), generation BIGINT NOT NULL DEFAULT 0,
		expires_at BIGINT NOT NULL DEFAULT 0, updated_at BIGINT NOT NULL DEFAULT 0, holder VARCHAR(64),
		motion_active BOOLEAN NOT NULL DEFAULT FALSE, transfer_node_id VARCHAR(64), transfer_expires_at BIGINT,
		UNIQUE KEY uq_assignments_function_resource (`+"`function`"+`, resource_id), KEY (owner_node_id)) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	s := Store{DB: db}
	t.Run("lifecycle and strict fences", func(t *testing.T) {
		acquire := func(function, node, holder string, now int64, want bool) *ClusterLease {
			t.Helper()
			lease, err := s.TryAcquireClusterLease(ctx, function, 1, node, holder, 10, now)
			if err != nil || (lease != nil) != want {
				t.Fatalf("acquire (%s, %s, %s, %d) = %+v, %v; want acquired=%t", function, node, holder, now, lease, err, want)
			}
			return lease
		}
		lease := *acquire("motion", "Node-A", "Process-A", 100, true)
		if lease != (ClusterLease{Function: "motion", ResourceID: 1, OwnerNodeID: "Node-A", Holder: "Process-A", Generation: 1, ExpiresAt: 110}) {
			t.Fatalf("new lease = %+v", lease)
		}
		if same := *acquire("motion", "Node-A", "Process-A", 100, true); same != lease {
			t.Fatalf("same-second acquisition = %+v", same)
		}
		acquire("motion", "Node-A", "process-a", 101, false)
		acquire("motion", "node-a", "Process-A", 101, false)
		acquire("MOTION", "Node-A", "Process-A", 101, false)
		acquire("motion", "Node-B", "Process-B", 101, false)
		active := true
		checkClusterLeaseMutation(t, true, clusterLeaseRenewResult(s.RenewClusterLease(ctx, lease, 10, 102, &active)))
		checkClusterLeaseMutation(t, true, clusterLeaseRenewResult(s.RenewClusterLease(ctx, lease, 10, 102, nil)))
		if ext := acquire("motion", "Node-A", "Process-A", 103, true); ext.Generation != 1 || ext.ExpiresAt != 113 {
			t.Fatalf("same-process extension = %+v", ext)
		}
		for _, mutate := range []func(*ClusterLease){
			func(l *ClusterLease) { l.Holder = "Process-A " },
			func(l *ClusterLease) { l.Holder = "process-a" },
			func(l *ClusterLease) { l.OwnerNodeID = "node-a" },
			func(l *ClusterLease) { l.Function = "MOTION" },
			func(l *ClusterLease) { l.ResourceID = 999 },
			func(l *ClusterLease) { l.Generation++ },
		} {
			wrong := lease
			mutate(&wrong)
			checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.RenewClusterLease(ctx, wrong, 10, 104, nil)))
			checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.ReleaseClusterLease(ctx, wrong, nil)))
		}
		state := readClusterLeaseTestState(t, ctx, db, 1)
		if !state.motion || state.expiry != 113 || state.updated != 103 {
			t.Fatalf("state after valid extension and rejected writes: %+v", state)
		}
		checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.RenewClusterLease(ctx, lease, 10, 113, nil)))
		fresh := *acquire("motion", "Node-A", "Process-A", 113, true)
		if fresh.Generation != 2 || fresh.ExpiresAt != 123 || readClusterLeaseTestState(t, ctx, db, 1).motion {
			t.Fatalf("expired same-process re-acquire = %+v", fresh)
		}
		checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.RenewClusterLease(ctx, lease, 10, 114, nil)))
		checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.ReleaseClusterLease(ctx, lease, nil)))
		checkClusterLeaseMutation(t, true, clusterLeaseRenewResult(s.ReleaseClusterLease(ctx, fresh, nil)))
		checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.ReleaseClusterLease(ctx, fresh, nil)))
		state = readClusterLeaseTestState(t, ctx, db, 1)
		if state.owner.Valid || state.holder.Valid || state.motion || state.generation != 2 || state.expiry != 0 || state.updated != 113 {
			t.Fatalf("released state = %+v", state)
		}
		if next := acquire("motion", "Node-B", "Process-B", 114, true); next.Generation != 3 {
			t.Fatalf("after release acquired %+v", next)
		}
	})

	t.Run("handoff and nullable legacy holder", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, "INSERT INTO assignments (`function`, resource_id, owner_node_id, generation, expires_at, updated_at, motion_active, transfer_node_id, transfer_expires_at) VALUES"+`
			('motion',2,'donor',5,120,100,TRUE,'recipient',130),
			('motion',3,NULL,0,0,100,FALSE,'other',120),
			('motion',4,'donor',1,110,100,TRUE,'recipient',130)`); err != nil {
			t.Fatal(err)
		}
		forged := ClusterLease{Function: "motion", ResourceID: 2, OwnerNodeID: "donor", Generation: 5, Holder: "proc"}
		checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.RenewClusterLease(ctx, forged, 10, 110, nil)))
		checkClusterLeaseMutation(t, false, clusterLeaseRenewResult(s.ReleaseClusterLease(ctx, forged, nil)))
		for _, tc := range []struct {
			resource, now, generation int64
			node                      string
		}{
			{2, 110, 0, "donor"},
			{2, 120, 0, "Recipient"},
			{2, 120, 6, "recipient"},
			{3, 119, 0, "stranger"},
			{3, 120, 1, "stranger"},
		} {
			got, err := s.TryAcquireClusterLease(ctx, "motion", tc.resource, tc.node, "proc", 10, tc.now)
			if err != nil || ((got == nil) != (tc.generation == 0)) || (got != nil && got.Generation != tc.generation) {
				t.Fatalf("handoff %+v: got %+v, %v", tc, got, err)
			}
			if got != nil {
				state := readClusterLeaseTestState(t, ctx, db, tc.resource)
				if state.recipient.Valid || state.transferExpiry.Valid || state.motion {
					t.Fatalf("takeover did not clear handoff/motion: %+v", state)
				}
			}
		}
		if _, err := db.ExecContext(ctx, `UPDATE assignments SET holder = 'proc' WHERE resource_id = 4`); err != nil {
			t.Fatal(err)
		}
		owned := ClusterLease{Function: "motion", ResourceID: 4, OwnerNodeID: "donor", Generation: 1, Holder: "proc"}
		inactive := false
		checkClusterLeaseMutation(t, true, clusterLeaseRenewResult(s.RenewClusterLease(ctx, owned, 10, 101, &inactive)))
		if readClusterLeaseTestState(t, ctx, db, 4).motion {
			t.Fatal("renew should set motion_active false")
		}
		now := int64(115)
		checkClusterLeaseMutation(t, true, clusterLeaseRenewResult(s.ReleaseClusterLease(ctx, owned, &now)))
		state := readClusterLeaseTestState(t, ctx, db, 4)
		if state.updated != now || state.owner.Valid || state.holder.Valid || state.expiry != 0 || state.generation != 1 ||
			state.recipient != (sql.NullString{String: "recipient", Valid: true}) || state.transferExpiry != (sql.NullInt64{Int64: 130, Valid: true}) {
			t.Fatalf("release did not preserve reservation: %+v", state)
		}
		if got, err := s.TryAcquireClusterLease(ctx, "motion", 4, "stranger", "proc", 10, now); err != nil || got != nil {
			t.Fatalf("third party acquired released reservation: %+v, %v", got, err)
		}
	})

	t.Run("concurrent creation and expired takeover", func(t *testing.T) {
		const contenders = 12
		for generation := int64(1); generation <= 4; generation++ {
			start := make(chan struct{})
			type result struct {
				lease *ClusterLease
				err   error
			}
			results := make(chan result, contenders)
			for i := 0; i < contenders; i++ {
				go func(i int) {
					<-start
					// Intentionally reuse a node ID across distinct processes.
					lease, err := s.TryAcquireClusterLease(ctx, "motion", 10, "node", fmt.Sprintf("p-%d", i), 10, generation*10)
					results <- result{lease, err}
				}(i)
			}
			close(start)
			var winners []*ClusterLease
			for i := 0; i < contenders; i++ {
				got := <-results
				if got.err != nil {
					t.Errorf("round %d: %v", generation, got.err)
				}
				if got.lease != nil {
					winners = append(winners, got.lease)
				}
			}
			if len(winners) != 1 || winners[0].Generation != generation {
				t.Fatalf("round %d: expected exactly one winner, got %v", generation, winners)
			}
			state := readClusterLeaseTestState(t, ctx, db, 10)
			if state.holder.String != winners[0].Holder || state.generation != generation || state.expiry != winners[0].ExpiresAt {
				t.Fatalf("round %d: persisted state differs from winner: %+v", generation, state)
			}
		}
	})
}

type clusterLeaseTestState struct {
	owner, holder, recipient    sql.NullString
	transferExpiry              sql.NullInt64
	generation, expiry, updated int64
	motion                      bool
}

func readClusterLeaseTestState(t *testing.T, ctx context.Context, db *sql.DB, resourceID int64) clusterLeaseTestState {
	t.Helper()
	var row clusterLeaseTestState
	if err := db.QueryRowContext(ctx, `SELECT owner_node_id, holder, transfer_node_id, transfer_expires_at,
		generation, expires_at, updated_at, motion_active FROM assignments WHERE resource_id = ?`, resourceID).
		Scan(&row.owner, &row.holder, &row.recipient, &row.transferExpiry, &row.generation, &row.expiry, &row.updated, &row.motion); err != nil {
		t.Fatal(err)
	}
	return row
}

type clusterLeaseMutationResult struct {
	ok  bool
	err error
}

func clusterLeaseRenewResult(ok bool, err error) clusterLeaseMutationResult {
	return clusterLeaseMutationResult{ok, err}
}

func checkClusterLeaseMutation(t *testing.T, want bool, got clusterLeaseMutationResult) {
	t.Helper()
	if got.err != nil || got.ok != want {
		t.Fatalf("mutation = %t, %v; want %t", got.ok, got.err, want)
	}
}
