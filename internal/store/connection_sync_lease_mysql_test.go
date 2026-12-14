package store

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"
)

func testLeasedConnectionSyncMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	provider := tuyaInventoryFixture{status: `[{"code":"switch_1","value":true},{"code":"switch_2","value":false}]`}
	owner, id, repo := setupTuyaSyncMySQL(t, ctx, db, &provider)
	mysqlExec(t, db, `UPDATE connections SET enabled=1`)
	lease, err := (ClusterLeaseDBClock{Store: repo.Store}).TryAcquireClusterLease(ctx, "connection_sync", 0, "node", "holder", 60)
	if err != nil || lease == nil {
		t.Fatalf("acquire: %v", err)
	}
	confirmed := func() bool { return true }
	for _, change := range []func(*ClusterLease){
		func(l *ClusterLease) { l.Generation++ }, func(l *ClusterLease) { l.Holder = "Holder" }, func(l *ClusterLease) { l.OwnerNodeID = "Node" },
	} {
		stale := *lease
		change(&stale)
		if err := repo.SyncLeasedConnection(ctx, owner.UserID, id, stale, confirmed); err != ErrInvalidClusterLease || provider.calls != 0 {
			t.Fatalf("stale preflight: %v calls=%d", err, provider.calls)
		}
	}
	unchanged := func() {
		mysqlWant(t, db, `SELECT COUNT(*) FROM switches`, "0")
		mysqlWant(t, db, `SELECT COUNT(*) FROM connections WHERE sync_revision=0 AND last_synced_at IS NULL`, "1")
	}
	// Local confirmation can disappear even while the SQL token is live.
	// Refuse at the final check, after staging the inventory and revision.
	checks := 0
	if err := repo.SyncLeasedConnection(ctx, owner.UserID, id, *lease, func() bool {
		checks++
		return checks < 4
	}); err != ErrInvalidClusterLease || checks != 4 {
		t.Fatalf("lost confirmation: checks=%d err=%v", checks, err)
	}
	unchanged()
	original := repo.Transport
	for _, change := range []string{"generation=generation+1", "holder='Holder'", "owner_node_id='Node'"} {
		repo.Transport = syncTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/v1.0/token" {
				mysqlExec(t, db, "UPDATE assignments SET "+change)
			}
			return original.RoundTrip(r)
		})
		if err := repo.SyncLeasedConnection(ctx, owner.UserID, id, *lease, confirmed); err != ErrInvalidClusterLease {
			t.Fatalf("%s during discovery: %v", change, err)
		}
		unchanged()
		mysqlExec(t, db, `UPDATE assignments SET generation=?, holder=?, owner_node_id=?`, lease.Generation, lease.Holder, lease.OwnerNodeID)
	}
	// Make the last locking SELECT start before expiry, then release the row
	// only after the DB clock has crossed it. No worker watchdog in this test.
	pending, resume := make(chan struct{}), make(chan struct{})
	repo.Transport = syncTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/v1.0/token" {
			close(pending)
			select {
			case <-resume:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return original.RoundTrip(r)
	})
	done := make(chan error, 1)
	go func() { done <- repo.SyncLeasedConnection(ctx, owner.UserID, id, *lease, confirmed) }()
	select {
	case <-pending:
	case err := <-done:
		t.Fatalf("preflight: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE assignments SET expires_at=UNIX_TIMESTAMP()+2`); err != nil {
		t.Fatal(err)
	}
	close(resume)
	waited := false
	for {
		var waiting, live bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM performance_schema.data_lock_waits),expires_at>UNIX_TIMESTAMP() FROM assignments`).Scan(&waiting, &live); err != nil {
			t.Fatal(err)
		}
		if !live {
			break
		}
		waited = waited || waiting
		time.Sleep(10 * time.Millisecond)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !waited || err != ErrInvalidClusterLease {
		t.Fatalf("waited before expiry=%v sync=%v", waited, err)
	}
	unchanged()
}
