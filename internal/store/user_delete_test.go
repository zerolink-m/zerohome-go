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

func TestDeleteUserTransaction(t *testing.T) {
	const actorID, sessionID, id = int64(11), int64(3), int64(7)
	const email = "target@example.test"
	p := Principal{UserID: actorID, SessionID: sessionID, Role: "admin"}
	lock := func(uid int64, role, email string, push bool) step {
		return step{kind: "query", query: lockUserForDelete, args: []any{uid}, data: [][]driver.Value{{role, email, push}}}
	}
	actor := lock(actorID, "admin", "actor@example.test", false)
	target := lock(id, "user", email, false)
	credential := step{kind: "query", query: lockUserDeleteSession, args: []any{sessionID, actorID}, data: [][]driver.Value{{int64(1)}}}
	guard := func(q string, args ...any) step { return step{kind: "query", query: q, args: args} }
	guards := []step{
		guard(`SELECT 1 FROM connections WHERE uid = ? LIMIT 1 FOR UPDATE`, id),
		guard(`SELECT 1 FROM cams WHERE owner = ? LIMIT 1 FOR UPDATE`, id),
		guard(`SELECT 1 FROM switches WHERE owner = ? LIMIT 1 FOR UPDATE`, id),
		guard(`SELECT 1 FROM invitations WHERE invited_by = ? OR recipient_id = ? OR LOWER(email) = LOWER(?) LIMIT 1 FOR UPDATE`, id, id, email),
		guard(`SELECT 1 FROM sharings WHERE uid = ? LIMIT 1 FOR UPDATE`, id),
		guard(`SELECT 1 FROM push_settings WHERE user_id = ? LIMIT 1 FOR UPDATE`, id),
		guard(`SELECT 1 FROM notification_jobs WHERE CAST(state AS BINARY) NOT IN ('sent', 'failed')
 AND JSON_CONTAINS(payload, JSON_ARRAY(CAST(? AS UNSIGNED)), '$.user_ids') LIMIT 1 FOR UPDATE`, id),
	}
	deletes := []step{
		{kind: "exec", query: `DELETE FROM sessions WHERE uid = ?`, args: []any{id}, affected: 2},
		{kind: "exec", query: `DELETE FROM favorites WHERE user_id = ?`, args: []any{id}, affected: 1},
		{kind: "exec", query: `DELETE FROM user_tile_layout WHERE user_id = ?`, args: []any{id}, affected: 1},
		{kind: "exec", query: `DELETE FROM users WHERE id = ?`, args: []any{id}, affected: 1},
	}
	base := []step{{kind: "begin"}, target, actor, credential}
	rb := step{kind: "rollback"}
	failure := errors.New("synthetic database failure")
	run := func(name string, id int64, sqlSteps []step, want error) {
		t.Run(name, func(t *testing.T) {
			if err := testStore(t, sqlSteps...).DeleteUser(t.Context(), p, id); !errors.Is(err, want) {
				t.Fatalf("DeleteUser() = %v, want %v", err, want)
			}
		})
	}
	complete := func(lockSteps []step, deletes []step, finish step) []step {
		out := append(append([]step{}, lockSteps...), guards...)
		return append(append(out, deletes...), finish)
	}
	run("success and private cascades", id, complete(base, deletes, step{kind: "commit"}), nil)
	otherAdmin := lock(id, "admin", email, false)
	run("admin target with surviving actor", id, complete([]step{{kind: "begin"}, otherAdmin, actor, credential}, deletes, step{kind: "commit"}), nil)
	run("self and last admin", actorID, []step{{kind: "begin"}, actor, credential, rb}, ErrUserDeleteSelf)
	missingTarget, missingActor, revokedCredential := target, actor, credential
	missingTarget.data, missingActor.data, revokedCredential.data = nil, nil, nil
	run("target missing", id, []step{{kind: "begin"}, missingTarget, actor, credential, rb}, ErrUserNotFound)
	run("actor removed by concurrent admin", id, []step{{kind: "begin"}, target, missingActor, rb}, ErrForbidden)
	run("actor demoted after bearer lookup", id, []step{{kind: "begin"}, target, lock(actorID, "user", "actor@example.test", false), rb}, ErrForbidden)
	run("actor revoked after bearer lookup", id, []step{{kind: "begin"}, target, actor, revokedCredential, rb}, ErrTokenInvalid)
	run("ascending locks with actor first", 19, []step{{kind: "begin"}, actor, lock(19, "user", email, true), credential, rb}, ErrUserDeleteLocked)
	run("push provider configured", id, []step{{kind: "begin"}, lock(id, "user", email, true), actor, credential, rb}, ErrUserDeleteLocked)
	for i, name := range []string{"connection", "camera", "switch", "invitation", "share", "push settings", "nonterminal delivery"} {
		sqlSteps := append(append([]step{}, base...), guards[:i+1]...)
		sqlSteps[len(sqlSteps)-1].data = [][]driver.Value{{int64(1)}}
		run("blocked by "+name, id, append(sqlSteps, rb), ErrUserDeleteLocked)
	}
	brokenGuard := guards[0]
	brokenGuard.err = failure
	run("dependency query error", id, append(append([]step{}, base...), brokenGuard, rb), failure)
	brokenDelete := append([]step{}, deletes...)
	brokenDelete[3].err = failure
	run("rollback after private rows deleted", id, complete(base, brokenDelete, rb), failure)
	run("commit error", id, complete(base, deletes, step{kind: "commit", err: failure}), failure)
	t.Run("bulk lock order and rollback on second blocker", func(t *testing.T) {
		const high = int64(19)
		blocked := lock(high, "user", "blocked@example.test", true)
		steps := complete([]step{{kind: "begin"}, target, actor, blocked, credential}, deletes, rb)
		failed, err := testStore(t, steps...).DeleteUsers(t.Context(), p, []int64{id, high})
		if failed != high || !errors.Is(err, ErrUserDeleteLocked) {
			t.Fatalf("failed=%d err=%v", failed, err)
		}
	})
	t.Run("bulk self rolls back earlier work", func(t *testing.T) {
		failed, err := testStore(t, complete(base, deletes, rb)...).DeleteUsers(t.Context(), p, []int64{id, actorID})
		if failed != actorID || !errors.Is(err, ErrUserDeleteSelf) {
			t.Fatalf("failed=%d err=%v", failed, err)
		}
	})
	t.Run("bulk rechecks credential before any deletion", func(t *testing.T) {
		steps := []step{{kind: "begin"}, target, actor, lock(19, "user", email, false), revokedCredential, rb}
		_, err := testStore(t, steps...).DeleteUsers(t.Context(), p, []int64{19, id})
		if !errors.Is(err, ErrTokenInvalid) {
			t.Fatal(err)
		}
	})
	t.Run("bulk reversed targets one commit", func(t *testing.T) {
		const high = int64(19)
		const highEmail = "high@example.test"
		steps := []step{{kind: "begin"}, target, actor, lock(high, "admin", highEmail, false), credential}
		for _, op := range append(append([]step{}, guards...), deletes...) {
			op.args = []any{high}
			if strings.Contains(op.query, "invitations") {
				op.args = []any{high, high, highEmail}
			}
			steps = append(steps, op)
		}
		steps = complete(steps, deletes, step{kind: "commit"})
		ids := []int64{high, id}
		failed, err := testStore(t, steps...).DeleteUsers(t.Context(), p, ids)
		if err != nil || failed != 0 || ids[0] != high {
			t.Fatalf("failed=%d err=%v ids=%v", failed, err, ids)
		}
	})

}

func TestDeleteUserRejectsUntrustedScopeBeforeSQL(t *testing.T) {
	admin := Principal{UserID: 1, SessionID: 2, Role: "admin"}
	for _, tc := range []struct {
		p    Principal
		id   int64
		want error
	}{
		{Principal{UserID: 7, SessionID: 2, Role: "user"}, 7, ErrForbidden},
		{Principal{UserID: 7, SessionID: 2, Role: "ADMIN"}, 9, ErrForbidden},
		{Principal{Role: "admin"}, 9, ErrForbidden},
		{Principal{UserID: 1, Role: "admin"}, 9, ErrTokenInvalid},
		{admin, 0, ErrUserNotFound},
		{admin, -1, ErrUserNotFound},
		{admin, math.MaxInt32 + 1, ErrUserNotFound},
	} {
		if err := testStore(t).DeleteUser(context.Background(), tc.p, tc.id); !errors.Is(err, tc.want) {
			t.Errorf("DeleteUser(%#v, %d) = %v, want %v", tc.p, tc.id, err, tc.want)
		}
	}
}

func TestDeleteUserMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_USER_DELETE_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("requires an isolated socket-only MySQL instance")
	}
	if dir := filepath.Dir(socket); filepath.Dir(dir) != "/tmp" || !strings.HasPrefix(filepath.Base(dir), "zerohome-user-delete-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-user-delete-mysql.*/mysql.sock")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var skipNetworking int
	if err := control.QueryRowContext(ctx, `SELECT @@skip_networking`).Scan(&skipNetworking); err != nil || skipNetworking != 1 {
		t.Fatal("requires a socket-only scratch MySQL server")
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	cfg.DBName = "zerohome_user_delete_test_" + hex.EncodeToString(nonce[:])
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
	testDeleteUserMySQL(t, ctx, db)
}

func testDeleteUserMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	exec := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	for _, stmt := range []string{
		`CREATE TABLE users (id INT PRIMARY KEY, role ENUM('admin','user') NOT NULL, email VARCHAR(255) NOT NULL, push VARCHAR(16))`,
		`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT NOT NULL, token_hash VARCHAR(64), FOREIGN KEY (uid) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE connections (uid INT NOT NULL, FOREIGN KEY (uid) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE cams (owner INT NOT NULL, last_used_by INT, FOREIGN KEY (owner) REFERENCES users(id) ON DELETE CASCADE, FOREIGN KEY (last_used_by) REFERENCES users(id) ON DELETE SET NULL)`,
		`CREATE TABLE switches (owner INT NOT NULL, FOREIGN KEY (owner) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE invitations (email VARCHAR(255), invited_by INT NOT NULL, recipient_id INT, FOREIGN KEY (invited_by) REFERENCES users(id) ON DELETE CASCADE, FOREIGN KEY (recipient_id) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE sharings (uid INT NOT NULL, FOREIGN KEY (uid) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE push_settings (user_id INT NOT NULL, FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE favorites (user_id INT NOT NULL, FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE user_tile_layout (user_id INT NOT NULL, FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)`,
		`CREATE TABLE notification_jobs (state VARCHAR(16) NOT NULL, payload JSON)`,
		`INSERT INTO users VALUES (2,'admin','first@example.test',NULL),(4,'user','target@example.test',NULL),(6,'admin','second@example.test',NULL),(8,'user','owner@example.test',NULL)`,
		`INSERT INTO sessions VALUES (1,2,'first-admin'),(2,4,'target'),(3,4,NULL),(4,6,'second-admin')`,
		`INSERT INTO cams VALUES (8,4)`,
		`INSERT INTO favorites VALUES (2),(4)`,
		`INSERT INTO user_tile_layout VALUES (2),(4)`,
		`INSERT INTO notification_jobs VALUES ('pending','{"user_ids":[4]}'),('pending','{"user_ids":[14]}'),('sent','{"user_ids":[4]}')`,
	} {
		exec(stmt)
	}
	s := Store{DB: db}
	first := Principal{UserID: 2, SessionID: 1, Role: "admin"}
	second := Principal{UserID: 6, SessionID: 4, Role: "admin"}
	checkCount := func(query string, want int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %d, want %d; %v", query, got, want, err)
		}
	}
	exec(`INSERT INTO users VALUES (9,'user','nine@example.test',NULL),(10,'user','ten@example.test',NULL)`)
	exec(`INSERT INTO sessions VALUES (9,9,'nine'),(10,10,'ten')`)
	exec(`INSERT INTO favorites VALUES (9),(10)`)
	exec(`INSERT INTO user_tile_layout VALUES (9),(10)`)
	wrong := first
	wrong.SessionID = second.SessionID
	if _, err := s.DeleteUsers(ctx, wrong, []int64{9, 10}); err != ErrTokenInvalid {
		t.Fatalf("another admin's credential: %v", err)
	}
	for _, tc := range []struct {
		id   int64
		want error
	}{{4, ErrUserDeleteLocked}, {8, ErrUserDeleteLocked}, {2, ErrUserDeleteSelf}, {99, ErrUserNotFound}} {
		if failed, err := s.DeleteUsers(ctx, first, []int64{10, tc.id}); failed != tc.id || err != tc.want {
			t.Fatalf("second target %d: failed=%d err=%v", tc.id, failed, err)
		}
		checkCount(`SELECT COUNT(*) FROM users WHERE id=10`, 1)
		checkCount(`SELECT COUNT(*) FROM sessions WHERE uid=10`, 1)
		checkCount(`SELECT COUNT(*) FROM favorites WHERE user_id=10`, 1)
		checkCount(`SELECT COUNT(*) FROM user_tile_layout WHERE user_id=10`, 1)
	}
	if failed, err := s.DeleteUsers(ctx, first, []int64{10, 9}); failed != 0 || err != nil {
		t.Fatalf("delete quiescent users: failed=%d err=%v", failed, err)
	}
	checkCount(`SELECT COUNT(*) FROM users WHERE id IN (9,10)`, 0)
	checkCount(`SELECT COUNT(*) FROM sessions WHERE uid IN (9,10)`, 0)
	checkCount(`SELECT COUNT(*) FROM favorites WHERE user_id IN (9,10)`, 0)
	checkCount(`SELECT COUNT(*) FROM user_tile_layout WHERE user_id IN (9,10)`, 0)
	if err := s.DeleteUser(ctx, first, 4); !errors.Is(err, ErrUserDeleteLocked) {
		t.Fatalf("pending JSON recipient must block user deletion: %v", err)
	}
	checkCount(`SELECT COUNT(*) FROM sessions WHERE uid=4`, 2)
	exec(`UPDATE notification_jobs SET state='failed' WHERE JSON_CONTAINS(payload, JSON_ARRAY(4), '$.user_ids') AND state='pending'`)
	exec(`CREATE TRIGGER reject_fixture_user_delete BEFORE DELETE ON users FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture rollback'`)
	if err := s.DeleteUser(ctx, first, 4); err == nil {
		t.Fatal("expected target delete to fail after removing private rows")
	}
	checkCount(`SELECT COUNT(*) FROM sessions WHERE uid=4`, 2)
	checkCount(`SELECT COUNT(*) FROM favorites WHERE user_id=4`, 1)
	checkCount(`SELECT COUNT(*) FROM user_tile_layout WHERE user_id=4`, 1)
	exec(`DROP TRIGGER reject_fixture_user_delete`)
	if err := s.DeleteUser(ctx, first, 4); err != nil {
		t.Fatal(err)
	}
	checkCount(`SELECT COUNT(*) FROM users WHERE id=4`, 0)
	checkCount(`SELECT COUNT(*) FROM sessions WHERE uid=4`, 0)
	checkCount(`SELECT COUNT(*) FROM favorites WHERE user_id=4`, 0)
	checkCount(`SELECT COUNT(*) FROM user_tile_layout WHERE user_id=4`, 0)
	checkCount(`SELECT COUNT(*) FROM favorites WHERE user_id=2`, 1)
	checkCount(`SELECT COUNT(*) FROM user_tile_layout WHERE user_id=2`, 1)
	checkCount(`SELECT COUNT(*) FROM cams WHERE owner=8 AND last_used_by IS NULL`, 1)
	checkCount(`SELECT COUNT(*) FROM notification_jobs`, 3)

	start, results := make(chan struct{}), make(chan error, 2)
	go func() { <-start; results <- s.DeleteUser(ctx, first, second.UserID) }()
	go func() { <-start; results <- s.DeleteUser(ctx, second, first.UserID) }()
	close(start)
	one, two := <-results, <-results
	if !((one == nil && errors.Is(two, ErrForbidden)) || (two == nil && errors.Is(one, ErrForbidden))) {
		t.Fatalf("expected one admin deletion and one locked-out actor; got %v, %v", one, two)
	}
	checkCount(`SELECT COUNT(*) FROM users WHERE role='admin'`, 1)
	checkCount(`SELECT COUNT(*) FROM sessions WHERE uid IN (2,6)`, 1)
}
