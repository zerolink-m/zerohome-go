package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestDeviceActivityNoDB(t *testing.T) {
	s := Store{}
	if err := s.RecordCameraUsed(context.Background(), 1, nil, time.Now()); !errors.Is(err, ErrNoDB) {
		t.Fatalf("record without DB: %v", err)
	}
}

func TestDeviceActivityMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_DEVICE_ACTIVITY_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("requires an isolated socket-only MySQL instance")
	}
	dir := filepath.Dir(socket)
	if filepath.Dir(dir) != "/tmp" || !strings.HasPrefix(filepath.Base(dir), "zerohome-device-activity-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-device-activity-mysql.*/mysql.sock")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var skipNetworking, mysqlxActive int
	if err := control.QueryRowContext(ctx, `SELECT @@skip_networking,
		EXISTS(SELECT 1 FROM information_schema.plugins WHERE plugin_name = 'mysqlx' AND plugin_status = 'ACTIVE')`).Scan(&skipNetworking, &mysqlxActive); err != nil || skipNetworking != 1 || mysqlxActive != 0 {
		t.Fatal("requires socket-only scratch MySQL (start with --skip-networking --mysqlx=OFF)")
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	cfg.DBName = "zerohome_device_activity_test_" + hex.EncodeToString(nonce[:])
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+cfg.DBName); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+cfg.DBName); err != nil {
			t.Error(err)
		}
	}()
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	// Use the activity column types and foreign keys from migration 49100, plus
	// unrelated state/metadata columns to detect unintended changes.
	exec(`CREATE TABLE users (id INT PRIMARY KEY) ENGINE=InnoDB`)
	exec(`CREATE TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT NOT NULL, updated_at BIGINT NOT NULL,
		last_used BIGINT, last_used_by INT, last_watched BIGINT, last_watched_by INT,
		FOREIGN KEY (last_used_by) REFERENCES users(id) ON DELETE SET NULL,
		FOREIGN KEY (last_watched_by) REFERENCES users(id) ON DELETE SET NULL) ENGINE=InnoDB`)
	exec(`CREATE TABLE switches (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT NOT NULL, updated_at BIGINT NOT NULL,
		state SMALLINT NOT NULL, state_updated_at BIGINT NOT NULL, last_used BIGINT, last_used_by INT,
		FOREIGN KEY (last_used_by) REFERENCES users(id) ON DELETE SET NULL) ENGINE=InnoDB`)
	exec(`INSERT INTO users VALUES (7), (9), (12)`)
	exec(`INSERT INTO cams (id, owner, enabled, updated_at) VALUES (1, 7, 1, 20), (2, 7, 0, 40)`)
	exec(`INSERT INTO switches (id, owner, enabled, updated_at, state, state_updated_at) VALUES (1, 7, 1, 20, 1, 10), (2, 7, 0, 40, 0, 30)`)

	s := Store{DB: db}
	owner := &Principal{UserID: 7, SessionID: 100, Role: "user"}
	invitee := &Principal{UserID: 9, SessionID: 101, Role: "user"}
	gone := &Principal{UserID: 11, SessionID: 102, Role: "user"}
	departing := &Principal{UserID: 12, SessionID: 103, Role: "user"}
	var null sql.NullInt64
	value := func(n int64) sql.NullInt64 { return sql.NullInt64{Int64: n, Valid: true} }
	for _, tc := range []struct {
		name, query string
		record      func(context.Context, int64, *Principal, time.Time) error
	}{
		{"camera used", `SELECT last_used, last_used_by FROM cams WHERE id = ?`, s.RecordCameraUsed},
		{"camera watched", `SELECT last_watched, last_watched_by FROM cams WHERE id = ?`, s.RecordCameraWatched},
		{"switch used", `SELECT last_used, last_used_by FROM switches WHERE id = ?`, s.RecordSwitchUsed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert := func(id int64, wantTS, wantActor sql.NullInt64) {
				t.Helper()
				var ts, actor sql.NullInt64
				if err := db.QueryRowContext(ctx, tc.query, id).Scan(&ts, &actor); err != nil {
					t.Fatal(err)
				}
				if ts != wantTS || actor != wantActor {
					t.Fatalf("row %d: timestamp/actor = %v/%v, want %v/%v", id, ts, actor, wantTS, wantActor)
				}
			}
			assert(1, null, null)
			// Use timestamps outside the INT range to exercise BIGINT storage.
			const base = int64(2_200_000_000)
			for _, step := range []struct {
				offset, wantOffset int64
				session            *Principal
				wantActor          sql.NullInt64
			}{
				{10, 10, invitee, value(9)}, // session UID, not owner or session ID
				{9, 10, owner, value(9)},    // stale session leaves the pair intact
				{8, 10, nil, value(9)},      // stale share does too
				{10, 10, nil, null},         // same-second share clears the previous actor
				{11, 11, owner, value(7)},
				{12, 12, gone, null}, // account missing at write time is not a write failure
				{13, 13, departing, value(12)},
			} {
				if err := tc.record(ctx, 1, step.session, time.Unix(base+step.offset, 123)); err != nil {
					t.Fatal(err)
				}
				assert(1, value(base+step.wantOffset), step.wantActor)
			}
			if err := tc.record(ctx, 404, owner, time.Unix(base+99, 0)); err != nil {
				t.Fatalf("missing device must be a no-op: %v", err)
			}
			assert(1, value(base+13), value(12))
			assert(2, null, null)

			canceled, stop := context.WithCancel(ctx)
			stop()
			if err := tc.record(canceled, 1, owner, time.Unix(base+99, 0)); !errors.Is(err, context.Canceled) {
				t.Fatalf("record with canceled context: %v", err)
			}
			assert(1, value(base+13), value(12))
		})
	}

	// Concurrent events leave the newest pair, regardless of lock ordering.
	errs := make(chan error, 2)
	start := make(chan struct{})
	for ts, actor := range map[int64]*Principal{2_200_000_020: owner, 2_200_000_021: departing} {
		go func() {
			<-start
			errs <- s.RecordCameraWatched(ctx, 1, actor, time.Unix(ts, 0))
		}()
	}
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	var used, usedBy, watched, watchedBy, updatedAt, enabled, ownerID int64
	if err := db.QueryRowContext(ctx, `SELECT last_used, last_used_by, last_watched, last_watched_by, updated_at, enabled, owner FROM cams WHERE id = 1`).Scan(&used, &usedBy, &watched, &watchedBy, &updatedAt, &enabled, &ownerID); err != nil {
		t.Fatal(err)
	}
	if used != 2_200_000_013 || usedBy != 12 || watched != 2_200_000_021 || watchedBy != 12 || updatedAt != 20 || enabled != 1 || ownerID != 7 {
		t.Fatalf("unexpected camera row: %d/%d %d/%d updated=%d enabled=%d owner=%d", used, usedBy, watched, watchedBy, updatedAt, enabled, ownerID)
	}
	var state, stateUpdatedAt int64
	if err := db.QueryRowContext(ctx, `SELECT state, state_updated_at, updated_at, enabled, owner FROM switches WHERE id = 1`).Scan(&state, &stateUpdatedAt, &updatedAt, &enabled, &ownerID); err != nil {
		t.Fatal(err)
	}
	if state != 1 || stateUpdatedAt != 10 || updatedAt != 20 || enabled != 1 || ownerID != 7 {
		t.Fatalf("unexpected switch row: state=%d state_updated=%d updated=%d enabled=%d owner=%d", state, stateUpdatedAt, updatedAt, enabled, ownerID)
	}

	exec(`DELETE FROM users WHERE id = 12`)
	for _, query := range []string{
		`SELECT COUNT(*) FROM cams WHERE id = 1 AND last_used = 2200000013 AND last_used_by IS NULL
			AND last_watched = 2200000021 AND last_watched_by IS NULL`,
		`SELECT COUNT(*) FROM switches WHERE id = 1 AND last_used = 2200000013 AND last_used_by IS NULL`,
	} {
		var count int
		if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil || count != 1 {
			t.Fatalf("actor deletion must clear actor but keep timestamp: count=%d, err=%v", count, err)
		}
	}
}
