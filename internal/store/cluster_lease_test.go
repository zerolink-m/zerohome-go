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
	t.Run("transactional camera handoff", func(t *testing.T) {
		testCameraHandoffMySQL(t, ctx, db)
	})
}

func TestCameraHandoffValidation(t *testing.T) {
	ctx := context.Background()
	s := ClusterLeaseDBClock{}
	for _, function := range []string{"healthcheck", "Motion"} {
		if _, err := s.ReserveCameraHandoff(ctx, function, []int64{1}, "receiver", 30, 10, 5); !errors.Is(err, ErrInvalidCameraHandoff) {
			t.Errorf("reserve with function %q: %v", function, err)
		}
	}
	if _, err := s.ReserveCameraHandoff(ctx, "ingest", []int64{1}, "receiver", 30, math.MaxInt64, 5); !errors.Is(err, ErrInvalidCameraHandoff) {
		t.Errorf("reserve with overflowing renew interval: %v", err)
	}
	if _, err := s.ReserveCameraHandoff(ctx, "ingest", []int64{1}, "receiver", 30, 10, 5); !errors.Is(err, ErrNoDB) {
		t.Errorf("reserve without DB: %v", err)
	}
	if _, err := s.ValidateCameraHandoff(ctx, CameraHandoff{}); !errors.Is(err, ErrInvalidCameraHandoff) {
		t.Errorf("validate empty handoff: %v", err)
	}
}

func testCameraHandoffMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	s := ClusterLeaseDBClock{Store{DB: db}}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL) ENGINE=InnoDB")
	exec("INSERT INTO camera_assignment_locks VALUES ('ingest', 0), ('motion', 0)")
	exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON) ENGINE=InnoDB`)
	exec(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	for _, node := range []string{"donor", "receiver-a", "receiver-b"} {
		exec(`INSERT INTO nodes VALUES (?, UNIX_TIMESTAMP()-60, UNIX_TIMESTAMP(), JSON_OBJECT('ingest', TRUE))`, node)
	}
	exec(`INSERT INTO node_capabilities VALUES ('receiver-a', 'ingest', 0), ('receiver-b', 'ingest', NULL)`)
	wanted := []int64{1001, 1002, 1003}
	seed := func(id int64) {
		exec("INSERT INTO assignments (`function`, resource_id, owner_node_id, generation, expires_at, updated_at, holder, motion_active) VALUES"+
			` ('ingest', ?, 'donor', 7, UNIX_TIMESTAMP()+300, 123, 'donor-process', TRUE)`, id)
	}
	seed(wanted[0])
	seed(wanted[1])
	assertNoReservation := func(receiver string) {
		t.Helper()
		if got, err := s.ReserveCameraHandoff(ctx, "ingest", wanted, receiver, 30, 20, 15); err != nil || got != nil {
			t.Fatalf("reserve for %s = %+v, %v; want no reservation", receiver, got, err)
		}
	}
	assertNoReservation("receiver-b") // Free desired work cannot be treated as claimed.
	seed(wanted[2])
	assertNoReservation("receiver-a") // No receiver capacity despite advertisement.
	exec(`UPDATE node_capabilities SET capacity = 1 WHERE node_id = 'receiver-a'`)
	exec(`UPDATE nodes SET started_at = heartbeat_at WHERE node_id = 'receiver-b'`)
	assertNoReservation("receiver-b") // Not yet stable.
	exec(`UPDATE nodes SET started_at = heartbeat_at - 60 WHERE node_id = 'receiver-b'`)

	before := readClusterLeaseTestState(t, ctx, db, wanted[2])
	var startTime int64
	if err := db.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP()").Scan(&startTime); err != nil {
		t.Fatal(err)
	}
	type result struct {
		handoff *CameraHandoff
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, receiver := range []string{"receiver-a", "receiver-b"} {
		go func(receiver string) {
			<-start
			handoff, err := s.ReserveCameraHandoff(ctx, "ingest", wanted, receiver, 30, 20, 15)
			results <- result{handoff, err}
		}(receiver)
	}
	close(start)
	var handoff *CameraHandoff
	for range 2 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.handoff != nil {
			if handoff != nil {
				t.Fatal("competing receivers both reserved work")
			}
			handoff = r.handoff
		}
	}
	if handoff == nil || handoff.Source != (ClusterLease{Function: "ingest", ResourceID: wanted[2], OwnerNodeID: "donor", Holder: "donor-process", Generation: 7, ExpiresAt: before.expiry}) {
		t.Fatalf("expected a reservation for the highest-ID donor task, got %+v", handoff)
	}
	var endTime int64
	if err := db.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP()").Scan(&endTime); err != nil {
		t.Fatal(err)
	}
	if handoff.ExpiresAt < startTime+60 || handoff.ExpiresAt > endTime+60 {
		t.Fatalf("reservation expiry %d is not DB time plus 3 * renew interval", handoff.ExpiresAt)
	}
	after := readClusterLeaseTestState(t, ctx, db, wanted[2])
	before.recipient, before.transferExpiry = sql.NullString{String: handoff.ReceiverNodeID, Valid: true}, sql.NullInt64{Int64: handoff.ExpiresAt, Valid: true}
	if after != before {
		t.Fatalf("reservation changed more than transfer fields: got %+v, want %+v", after, before)
	}

	validate := func(token CameraHandoff, want bool) {
		t.Helper()
		if got, err := s.ValidateCameraHandoff(ctx, token); got != want || err != nil {
			t.Fatalf("validate %+v = %t, %v; want %t", token, got, err, want)
		}
	}
	validate(*handoff, true)
	for _, mutate := range []func(*CameraHandoff){
		func(h *CameraHandoff) { h.Source.OwnerNodeID = "Donor" },
		func(h *CameraHandoff) { h.Source.Holder = "Donor-process" },
		func(h *CameraHandoff) { h.Source.Generation-- },
		func(h *CameraHandoff) { h.ReceiverNodeID = strings.ToUpper(h.ReceiverNodeID) },
		func(h *CameraHandoff) { h.ExpiresAt++ },
	} {
		bad := *handoff
		mutate(&bad)
		validate(bad, false)
	}
	if renewed, err := s.RenewClusterLease(ctx, handoff.Source, 600, nil); renewed == nil || err != nil {
		t.Fatalf("renew while reserved: %+v, %v", renewed, err)
	}
	validate(*handoff, true) // Donor expiry is not part of the identity fence.
	exec("UPDATE assignments SET expires_at = UNIX_TIMESTAMP() WHERE resource_id = ?", wanted[2])
	validate(*handoff, false)
	exec("UPDATE assignments SET expires_at = UNIX_TIMESTAMP()+300, transfer_expires_at = UNIX_TIMESTAMP() WHERE resource_id = ?", wanted[2])
	expired := *handoff
	expired.ExpiresAt = readClusterLeaseTestState(t, ctx, db, wanted[2]).transferExpiry.Int64
	validate(expired, false)
	// The expired request is replaceable; a valid request does not preempt
	// the donor, and it survives the donor's normal fenced release.
	next, err := s.ReserveCameraHandoff(ctx, "ingest", wanted, handoff.ReceiverNodeID, 300, 20, 15)
	if next == nil || err != nil {
		t.Fatalf("replace expired reservation: %+v, %v", next, err)
	}
	validate(*handoff, false)
	validate(*next, true)
	outgoing, err := s.OutgoingCameraHandoffs(ctx, "ingest", "donor")
	if err != nil || len(outgoing) != 1 || outgoing[0] != *next {
		t.Fatalf("outgoing reservations: %+v, %v", outgoing, err)
	}
	if ok, err := s.CheckCameraDrain(ctx, *next, 15); !ok || err != nil {
		t.Fatalf("expected eligible drain: %t, %v", ok, err)
	}
	if ok, err := s.ReleaseCameraHandoff(ctx, *handoff, 15); ok || err != nil {
		t.Fatalf("released replaced reservation: %t, %v", ok, err)
	}
	stale := func() {
		exec(`UPDATE nodes SET heartbeat_at = UNIX_TIMESTAMP()-31 WHERE node_id = ?`, next.ReceiverNodeID)
	}
	fresh := func() {
		exec(`UPDATE nodes SET heartbeat_at = UNIX_TIMESTAMP() WHERE node_id = ?`, next.ReceiverNodeID)
	}
	stale()
	if ok, err := s.CheckCameraDrain(ctx, *next, 15); ok || err != nil {
		t.Fatalf("stale receiver accepted: %t, %v", ok, err)
	}
	if ok, err := s.ReleaseCameraHandoff(ctx, *next, 15); ok || err != nil {
		t.Fatalf("released to stale receiver: %t, %v", ok, err)
	}
	validate(*next, true)
	fresh()
	acquire := func(receiver string, want bool) *ClusterLease {
		t.Helper()
		got, err := s.TryAcquireCameraLease(ctx, "ingest", wanted[2], receiver, "new-process", 60, 15)
		if (got != nil) != want || err != nil {
			t.Fatalf("acquire for %s: %+v, %v; want acquired=%t", receiver, got, err, want)
		}
		return got
	}
	acquire(next.ReceiverNodeID, false)
	ok, err := s.ReleaseCameraHandoff(ctx, *next, 15)
	checkClusterLeaseMutation(t, true, clusterLeaseRenewResult(ok, err))
	validate(*next, false)
	acquire("other-node", false)
	stale()
	acquire(next.ReceiverNodeID, false)
	fresh()
	if got := acquire(next.ReceiverNodeID, true); got.Generation != next.Source.Generation+1 {
		t.Fatalf("receiver took over without advancing generation: %+v", got)
	}
	if state := readClusterLeaseTestState(t, ctx, db, wanted[2]); state.recipient.Valid || state.transferExpiry.Valid || state.motion {
		t.Fatalf("takeover did not clear transfer and motion fields: %+v", state)
	}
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
