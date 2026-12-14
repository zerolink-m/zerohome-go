package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestNotificationQueueValidation(t *testing.T) {
	s := Store{}
	ctx := context.Background()
	claim := NotificationClaim{ID: 1, NodeID: "test-node", Generation: 1}
	if jobs, err := s.ClaimNotificationJobs(ctx, "", 0, 0, 0); len(jobs) != 0 || err != nil {
		t.Fatalf("zero limit: %v", err)
	}
	for _, node := range []string{"", strings.Repeat("é", 65), "\xff"} {
		if _, err := s.ClaimNotificationJobs(ctx, node, 0, 1, 1); err != ErrInvalidNotificationClaim {
			t.Fatalf("invalid node: %v", err)
		}
	}
	if _, err := s.ClaimNotificationJobs(ctx, claim.NodeID, math.MaxInt64, 1, 1); err != ErrInvalidNotificationClaim {
		t.Fatalf("overflow: %v", err)
	}
	if _, err := s.ClaimNotificationJobs(ctx, claim.NodeID, 0, 1, 1); err != ErrNoDB {
		t.Fatalf("nil DB: %v", err)
	}
	if _, err := s.RenewNotificationClaim(ctx, claim, 0, 0); err != ErrInvalidNotificationClaim {
		t.Fatalf("zero TTL: %v", err)
	}
	if _, err := s.CompleteNotificationJob(ctx, NotificationClaim{}, 0); err != ErrInvalidNotificationClaim {
		t.Fatalf("invalid claim: %v", err)
	}
	if _, err := s.FailNotificationJob(ctx, claim, 0, 0, nil); err != ErrInvalidNotificationClaim {
		t.Fatalf("invalid attempts: %v", err)
	}
}

func TestNotificationRetryDelay(t *testing.T) {
	for i, want := range []int64{15, 15, 30, 60, 120, 240, 300, 300} {
		if got := notificationRetryDelay(int64(i)); got != want {
			t.Errorf("attempt %d: delay = %d, want %d", i, got, want)
		}
	}
	if notificationRetryDelay(math.MaxInt64) != 300 {
		t.Fatal("large attempts must saturate")
	}
}

func TestNotificationDeliveredMerge(t *testing.T) {
	merged, err := mergeNotificationDelivered([]byte(`{"delivered":[5,true,"6",2.5,2.0,5,-0,18446744073709551615],"other":{"n":9007199254740993}}`), []int64{5, 0, 7, 7})
	if err != nil || string(merged["delivered"]) != `[5,0,18446744073709551615,7]` || string(merged["other"]) != `{"n":9007199254740993}` {
		t.Fatal("merge must preserve ordered unique integer IDs and unrelated data")
	}
	for _, input := range []string{"", "null", `[1,2]`, `{"delivered":null}`, `{"delivered":"invalid"}`} {
		merged, err := mergeNotificationDelivered([]byte(input), []int64{7, 7})
		if err != nil || string(merged["delivered"]) != `[7]` {
			t.Fatal("merge must tolerate non-object or non-array values")
		}
	}
}

func TestNotificationQueueErrorRedaction(t *testing.T) {
	cause := errors.New("synthetic sensitive value")
	err := notificationQueueError(context.Background(), "claim", cause)
	if !errors.Is(err, ErrNotificationQueueDB) || errors.Is(err, cause) || strings.Contains(err.Error(), cause.Error()) {
		t.Fatal("queue error exposes its underlying cause")
	}
}

func TestNotificationQueueMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_NOTIFICATION_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("set ZEROHOME_NOTIFICATION_TEST_MYSQL_SOCKET for disposable MySQL")
	}
	if filepath.Dir(filepath.Dir(socket)) != "/tmp" || !strings.HasPrefix(filepath.Base(filepath.Dir(socket)), "zerohome-notification-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-notification-mysql.*/mysql.sock")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal("open scratch MySQL")
	}
	defer control.Close()
	var skipNetworking int
	if err := control.QueryRowContext(ctx, `SELECT @@skip_networking`).Scan(&skipNetworking); err != nil || skipNetworking != 1 {
		t.Fatal("requires a socket-only scratch MySQL server")
	}
	var id [12]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_notification_test_" + hex.EncodeToString(id[:])
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema+` COLLATE utf8mb4_0900_ai_ci`); err != nil {
		t.Fatal("create scratch schema")
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+schema); err != nil {
			t.Error("drop scratch schema")
		}
	}()
	cfg.DBName = schema
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal("open scratch schema")
	}
	defer db.Close()
	s := Store{DB: db}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Shape from pinned Alembic revision 47600_notify_photo.
	exec(`CREATE TABLE notification_jobs (
		id BIGINT PRIMARY KEY AUTO_INCREMENT, kind VARCHAR(32) NOT NULL,
		device_type VARCHAR(16), device_id INT, message TEXT NOT NULL, photo_key VARCHAR(255), payload JSON,
		state VARCHAR(16) NOT NULL DEFAULT 'pending', attempts INT NOT NULL DEFAULT 0,
		available_at BIGINT NOT NULL, claimed_by VARCHAR(64), claimed_generation BIGINT,
		created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL,
		INDEX ix_notification_jobs_state_available (state, available_at)
	) ENGINE=InnoDB`)
	exec(`INSERT INTO notification_jobs (id, kind, message, state, attempts, available_at, created_at, updated_at) VALUES
		(1, 'motion', 'fixture', 'pending', 0, 99, 90, 90),
		(2, 'motion', 'fixture', 'sending', 3, 98, 90, 90),
		(3, 'motion', 'fixture', 'pending', 0, 99, 90, 90),
		(4, 'motion', 'fixture', 'pending', 0, 101, 90, 90),
		(5, 'motion', 'fixture', 'sent', 1, 90, 90, 90),
		(6, 'motion', 'fixture', 'failed', 1, 90, 90, 90),
		(7, 'motion', 'fixture', 'pending', 2147483647, 90, 90, 90)`)
	exec(`UPDATE notification_jobs SET claimed_by='old', claimed_generation=3 WHERE id=2`)
	exec(`UPDATE notification_jobs SET payload=? WHERE id IN (1, 2)`, `{"photo_jpeg_b64":"fixture","delivered":[1,true,2,1],"keep":"yes"}`)
	claim := func(node string, now int64, limit int) []NotificationClaim {
		t.Helper()
		jobs, err := s.ClaimNotificationJobs(ctx, node, now, limit, 10)
		if err != nil {
			t.Fatal(err)
		}
		return jobs
	}
	expect := func(want bool, ok bool, err error) {
		t.Helper()
		if ok != want || err != nil {
			t.Fatalf("mutation = %v, %v; want %v", ok, err, want)
		}
	}

	won := claim("Node", 100, 2)
	if len(won) != 2 || won[0] != (NotificationClaim{2, "Node", 4}) || won[1] != (NotificationClaim{1, "Node", 1}) {
		t.Fatalf("claim order or fence incorrect: %+v", won)
	}
	if next := claim("other", 100, 10); len(next) != 1 || next[0].ID != 3 {
		t.Fatal("expected only the due row left by limit")
	}
	if len(claim("other", 100, 10)) != 0 {
		t.Fatal("claimed live, future, exhausted, or terminal job")
	}
	ok, err := s.CompleteNotificationJob(ctx, NotificationClaim{2, "old", 3}, 100)
	expect(false, ok, err) // an expired sending job was taken over
	ok, err = s.RenewNotificationClaim(ctx, won[0], 100, 10)
	expect(true, ok, err) // matched no-op with default clientFoundRows=false
	ok, err = s.RenewNotificationClaim(ctx, won[0], 105, 10)
	expect(true, ok, err)
	ok, err = s.RenewNotificationClaim(ctx, won[1], 110, 10)
	expect(false, ok, err) // exact expiration
	wrongNode := won[0]
	wrongNode.NodeID = "node"
	ok, err = s.CompleteNotificationJob(ctx, wrongNode, 109)
	expect(false, ok, err)

	ok, err = s.FailNotificationJob(ctx, won[1], 110, 2, []int64{2, 3, 3})
	expect(true, ok, err) // expired but not yet replaced
	assertRow := func(id int64, state string, attempts, available, updated int64, delivered, photo, keep string) {
		t.Helper()
		var gotState string
		var a, at, u int64
		var d, p, k string
		err := db.QueryRowContext(ctx, `SELECT state, attempts, available_at, updated_at,
			COALESCE(JSON_EXTRACT(payload, '$.delivered'), ''), COALESCE(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.photo_jpeg_b64')), ''),
			COALESCE(JSON_UNQUOTE(JSON_EXTRACT(payload, '$.keep')), '') FROM notification_jobs WHERE id = ?`, id).
			Scan(&gotState, &a, &at, &u, &d, &p, &k)
		if err != nil || gotState != state || a != attempts || at != available || u != updated || strings.ReplaceAll(d, " ", "") != delivered || p != photo || k != keep {
			t.Fatalf("job %d did not match expected persistence state: %v", id, err)
		}
	}
	assertRow(1, "pending", 1, 125, 110, `[1,2,3]`, "fixture", "yes")
	ok, err = s.CompleteNotificationJob(ctx, won[0], 115)
	expect(true, ok, err) // exact expiration without takeover
	assertRow(2, "sent", 4, 115, 115, `[1,true,2,1]`, "", "yes")
	ok, err = s.CompleteNotificationJob(ctx, won[0], 116)
	expect(false, ok, err)
	exec(`UPDATE notification_jobs SET state='sent' WHERE id IN (3,4)`)
	if len(claim("Node", 124, 1)) != 0 {
		t.Fatal("retry became eligible before backoff elapsed")
	}

	// Race for the single due retry. Whichever wins, every mutation using the
	// original generation must miss, even if the same node reclaimed it.
	type result struct {
		jobs []NotificationClaim
		err  error
	}
	start, results := make(chan struct{}), make(chan result, 8)
	for range cap(results) {
		go func() {
			<-start
			jobs, err := s.ClaimNotificationJobs(ctx, "Node", 125, 1, 10)
			results <- result{jobs, err}
		}()
	}
	close(start)
	var reclaimed []NotificationClaim
	for range cap(results) {
		r := <-results
		if r.err != nil {
			t.Error(r.err)
		}
		reclaimed = append(reclaimed, r.jobs...)
	}
	if len(reclaimed) != 1 || reclaimed[0] != (NotificationClaim{1, "Node", 2}) {
		t.Fatalf("retry race did not yield one new fence: %+v", reclaimed)
	}
	ok, err = s.RenewNotificationClaim(ctx, won[1], 126, 10)
	expect(false, ok, err)
	ok, err = s.CompleteNotificationJob(ctx, won[1], 126)
	expect(false, ok, err)
	ok, err = s.FailNotificationJob(ctx, won[1], 126, 2, []int64{99})
	expect(false, ok, err)
	ok, err = s.FailNotificationJob(ctx, reclaimed[0], math.MaxInt64, 3, []int64{99})
	if ok || err != ErrInvalidNotificationClaim {
		t.Fatalf("retry time overflow: %v, %v", ok, err)
	}
	assertRow(1, "sending", 2, 135, 125, `[1,2,3]`, "fixture", "yes")
	ok, err = s.FailNotificationJob(ctx, reclaimed[0], 127, 2, []int64{3, 4})
	expect(true, ok, err)
	assertRow(1, "failed", 2, 135, 127, `[1,2,3,4]`, "", "yes")

	exec(`UPDATE notification_jobs SET state='pending', available_at=140 WHERE id=4`)
	withoutProgress := claim("Node", 140, 1)
	if len(withoutProgress) != 1 || withoutProgress[0].ID != 4 {
		t.Fatal("expected the job without a payload")
	}
	ok, err = s.FailNotificationJob(ctx, withoutProgress[0], 140, 1, nil)
	expect(true, ok, err)
	assertRow(4, "failed", 1, 150, 140, "", "", "")
	var payloadIsNull bool
	if err := db.QueryRowContext(ctx, `SELECT payload IS NULL FROM notification_jobs WHERE id=4`).Scan(&payloadIsNull); err != nil || !payloadIsNull {
		t.Fatal("terminal failure without progress must preserve SQL NULL payload")
	}
}

func TestStandaloneNotificationsEnabled(t *testing.T) {
	standalone := []driver.Value{"CLUSTER_ENABLED", []byte("false")}
	enabled := []driver.Value{"NOTIFY_ENABLED", []byte("true")}
	for _, tc := range []struct {
		name string
		rows [][]driver.Value
		err  error
		want bool
	}{
		{"standalone", [][]driver.Value{enabled, standalone}, nil, true},
		{"cluster", [][]driver.Value{enabled, {"CLUSTER_ENABLED", "true"}}, nil, false},
		{"ambiguous", [][]driver.Value{enabled, {"CLUSTER_ENABLED", `"false"`}}, nil, false},
		{"duplicate", [][]driver.Value{enabled, standalone, standalone}, nil, false},
		{"missing mode", [][]driver.Value{enabled}, nil, false},
		{"missing notify", [][]driver.Value{standalone}, nil, false},
		{"disabled", [][]driver.Value{standalone, {"NOTIFY_ENABLED", "false"}}, nil, false},
		{"read error", nil, errors.New("private detail"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, step{kind: "query", query: notificationModeSQL, data: tc.rows, err: tc.err})
			if s.StandaloneNotificationsEnabled(t.Context()) != tc.want {
				t.Fatal("unexpected authorization")
			}
		})
	}
}
