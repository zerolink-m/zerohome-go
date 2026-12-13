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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestDeleteSwitchTransaction(t *testing.T) {
	owner := Principal{UserID: 7, Role: "user"}
	guest := Principal{UserID: 8, Role: "user"}
	admin := Principal{UserID: 9, Role: "admin"}
	const id int64 = 11
	const off = int64(0)
	quiet := []driver.Value{owner.UserID, "user", off, off, off, false, true}
	lock := func(p Principal, row []driver.Value) step {
		query, args := lockSwitchForDelete, []any{id}
		if p.Role != "admin" {
			query += switchWriteGrant
			args = append(args, p.UserID, p.UserID)
		}
		q := step{kind: "query", query: query + ` FOR UPDATE`, args: args}
		if row != nil {
			q.data = [][]driver.Value{row}
		}
		return q
	}
	with := func(p Principal, column int, value driver.Value) step {
		row := append([]driver.Value(nil), quiet...)
		row[column] = value
		return lock(p, row)
	}
	checks := []step{
		{kind: "query", query: lockSwitchChildren, args: []any{id}},
		{kind: "query", query: lockSwitchJobs, args: []any{id}},
	}
	writes := []step{
		{kind: "exec", query: `DELETE FROM invitations WHERE device_type = 'switches' AND device_id = ?`, args: []any{id}, affected: 2},
		{kind: "exec", query: `DELETE FROM sharings WHERE device_type = 'switches' AND device_id = ?`, args: []any{id}, affected: 1},
		{kind: "exec", query: `DELETE FROM favorites WHERE device_type = 'switches' AND device_id = ? AND CAST(device_type AS BINARY) = 'switches'`, args: []any{id}, affected: 2},
		{kind: "exec", query: `DELETE FROM user_tile_layout WHERE area = 'switches' AND tile_key = ?
 AND CAST(area AS BINARY) = 'switches' AND CAST(tile_key AS BINARY) = ?`, args: []any{"switch:11", "switch:11"}, affected: 2},
		{kind: "exec", query: `DELETE FROM switches WHERE id = ? AND owner = ?`, args: []any{id, owner.UserID}, affected: 1},
	}
	commit, rollback := step{kind: "commit"}, step{kind: "rollback"}
	run := func(name string, p Principal, want error, sequences ...[]step) {
		t.Run(name, func(t *testing.T) {
			steps := []step{{kind: "begin"}}
			for _, sequence := range sequences {
				steps = append(steps, sequence...)
			}
			if err := testStore(t, steps...).DeleteSwitch(context.Background(), p, id); !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
	for _, p := range []Principal{owner, admin} {
		run(p.Role+" commits only pinned cascade", p, nil, []step{lock(p, quiet)}, checks, writes, []step{commit})
		run(p.Role+" cannot delete synced switch", p, ErrSwitchSynced, []step{with(p, 1, "auto"), rollback})
	}
	run("hidden or missing", guest, ErrSwitchNotFound, []step{lock(guest, nil), rollback})
	run("visible guest cannot manage", guest, ErrSwitchNotManageable, []step{with(guest, 2, int64(1)), rollback})
	run("unknown provenance", owner, ErrSwitchDeleteLocked, []step{with(owner, 1, "other"), rollback})
	for i, name := range []string{"enabled", "notification enabled", "on state", "externally linked", "not local"} {
		values := []driver.Value{int64(1), int64(1), int64(1), true, false}
		run(name, owner, ErrSwitchDeleteLocked, []step{with(owner, i+2, values[i]), rollback})
	}
	for i, name := range []string{"child would cascade", "unfinished jobs"} {
		blocked := checks[i]
		blocked.data = [][]driver.Value{{int64(1)}}
		run(name, owner, ErrSwitchDeleteLocked, []step{lock(owner, quiet)}, checks[:i], []step{blocked, rollback})
	}
	failure := errors.New("synthetic database failure")
	bad := writes[3]
	bad.err = failure
	run("cleanup failure", owner, failure, []step{lock(owner, quiet)}, checks, writes[:3], []step{bad, rollback})
	t.Run("requires exactly one target row", func(t *testing.T) {
		steps := append([]step{{kind: "begin"}, lock(owner, quiet)}, checks...)
		steps = append(steps, writes[:4]...)
		last := writes[4]
		last.affected = 0
		s := testStore(t, append(steps, last, rollback)...)
		if err := s.DeleteSwitch(context.Background(), owner, id); err == nil {
			t.Fatal("zero target rows should roll back")
		}
	})
	run("commit failure", owner, failure, []step{lock(owner, quiet)}, checks, writes, []step{{kind: "commit", err: failure}})
	second := lock(owner, nil)
	second.args = []any{int64(12), owner.UserID, owner.UserID}
	for _, tc := range []struct {
		name           string
		partial        bool
		queryErr, want error
		end            step
	}{
		{"atomic stops and rolls back prior cleanup", false, nil, ErrSwitchNotFound, rollback},
		{"partial commits prior cleanup", true, nil, nil, commit},
		{"unexpected failure aborts partial", true, failure, failure, rollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]step{{kind: "begin"}, lock(owner, quiet)}, checks...)
			steps = append(steps, writes...)
			second.err = tc.queryErr
			s := testStore(t, append(steps, second, tc.end)...)
			results, err := s.DeleteSwitches(context.Background(), owner, []int64{id, 12, 0}, tc.partial)
			if !errors.Is(err, tc.want) || err != nil && results != nil || err == nil && !slices.Equal(results, []error{nil, ErrSwitchNotFound, ErrSwitchNotFound}) {
				t.Fatalf("results %v, error %v", results, err)
			}
		})
	}
	t.Run("all rejected rolls back", func(t *testing.T) {
		s := testStore(t, step{kind: "begin"}, with(owner, 1, "auto"), rollback)
		results, err := s.DeleteSwitches(context.Background(), owner, []int64{id, math.MaxInt32 + 1}, true)
		if err != nil || !slices.Equal(results, []error{ErrSwitchSynced, ErrSwitchNotFound}) {
			t.Fatalf("results %v, error %v", results, err)
		}
	})
}

func TestDeleteSwitchRejectsInvalidScopeWithoutSQL(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	for _, p := range []Principal{{UserID: 7, Role: "Admin"}, {Role: "admin"}} {
		if err := s.DeleteSwitch(ctx, p, 11); !errors.Is(err, ErrForbidden) {
			t.Fatalf("invalid actor: %v", err)
		}
	}
	for _, id := range []int64{0, -1, math.MaxInt32 + 1} {
		if err := s.DeleteSwitch(ctx, Principal{UserID: 7, Role: "user"}, id); !errors.Is(err, ErrSwitchNotFound) {
			t.Fatalf("invalid ID %d: %v", id, err)
		}
	}
}

func TestDeleteSwitchMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_SWITCH_DELETE_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("requires an isolated socket-only MySQL instance")
	}
	dir := filepath.Dir(socket)
	if filepath.Dir(dir) != "/tmp" || !strings.HasPrefix(filepath.Base(dir), "zerohome-switch-delete-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-switch-delete-mysql.*/mysql.sock")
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
	var skipNetworking int
	if err := control.QueryRowContext(ctx, `SELECT @@skip_networking`).Scan(&skipNetworking); err != nil || skipNetworking != 1 {
		t.Fatalf("requires a socket-only server: skip_networking=%d, error=%v", skipNetworking, err)
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	cfg.DBName = "zerohome_switch_delete_test_" + hex.EncodeToString(nonce[:])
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
	// Relevant columns from the pinned schema, including the cascading parent
	// FK. A malformed hierarchy can attach a child to an otherwise local row.
	for _, stmt := range []string{
		`CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255))`,
		`CREATE TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, enabled SMALLINT NOT NULL)`,
		`CREATE TABLE connection_resources (id INT PRIMARY KEY, connection_id INT, external_id VARCHAR(255), resource_type VARCHAR(16), available SMALLINT, capabilities JSON)`,
		`CREATE TABLE switches (id INT PRIMARY KEY, owner INT NOT NULL, added_by ENUM('user','auto') NOT NULL DEFAULT 'user',
			enabled SMALLINT NOT NULL DEFAULT 0, notify SMALLINT NOT NULL DEFAULT 0, state SMALLINT NOT NULL DEFAULT 0,
			control_protocol VARCHAR(255), control_metadata JSON, connection_id INT, external_id VARCHAR(255),
			external_switch_channel VARCHAR(128), is_main SMALLINT NOT NULL DEFAULT 0, parent INT,
			FOREIGN KEY (parent) REFERENCES switches(id) ON DELETE CASCADE)`,
		`CREATE TABLE invitations (device_type ENUM('cams','switches','connections'), device_id INT, email VARCHAR(255), status VARCHAR(16), recipient_id INT, KEY (device_type, device_id))`,
		`CREATE TABLE sharings (device_type ENUM('cams','switches'), device_id INT, KEY (device_type, device_id))`,
		`CREATE TABLE favorites (user_id INT, device_type VARCHAR(16), device_id INT, position INT, added_at BIGINT,
			KEY (device_type, device_id), UNIQUE (user_id, device_type, device_id))`,
		`CREATE TABLE user_tile_layout (user_id INT, area VARCHAR(16), tile_key VARCHAR(32), position INT,
			PRIMARY KEY (user_id, area, tile_key), KEY (area, tile_key))`,
		`CREATE TABLE push_settings (device_type ENUM('cams','switches'), device_id INT)`,
		`CREATE TABLE notification_jobs (device_type VARCHAR(16), device_id INT, state VARCHAR(16) NOT NULL)`,
		`INSERT INTO users VALUES (7, 'owner@example.test'), (8, 'guest@example.test'), (9, 'admin@example.test')`,
		`INSERT INTO connections VALUES (16, 7, 1)`,
		`INSERT INTO switches (id, owner) VALUES (11,7),(12,7),(13,7),(14,7),(15,7),(16,7),(17,7),(18,7),(19,7),(20,7),(21,7),(22,7),(23,7),(24,7),(25,7),(26,7),(27,7)`,
		`UPDATE switches SET control_protocol = 'tuya_local', control_metadata = '{"device_id":"fixture"}' WHERE id = 11`,
		`UPDATE switches SET enabled = 1 WHERE id = 13`,
		`UPDATE switches SET parent = 14 WHERE id = 15`,
		`UPDATE switches SET enabled = 1, added_by = 'auto', connection_id = 16, external_id = 'fixture', is_main = 1 WHERE id = 16`,
		`UPDATE switches SET control_protocol = 'custom' WHERE id = 17`,
		`UPDATE switches SET control_protocol = 'tuya_cloud' WHERE id = 18`,
		`UPDATE switches SET external_id = 'fixture' WHERE id = 19`,
		`UPDATE switches SET control_metadata = '{}' WHERE id = 20`,
		`UPDATE switches SET state = 1 WHERE id = 21`,
		`UPDATE switches SET notify = 1 WHERE id = 22`,
		`UPDATE switches SET external_switch_channel = 'fixture' WHERE id = 23`,
		`UPDATE switches SET is_main = 1 WHERE id = 24`,
		`INSERT INTO invitations VALUES ('switches',11,'guest@example.test','accepted',8), ('cams',11,'guest@example.test','accepted',8),
			('connections',16,'guest@example.test','accepted',8), ('switches',13,'GUEST@example.test','accepted',8)`,
		`INSERT INTO sharings VALUES ('switches',11), ('cams',11), ('switches',12)`,
		`INSERT INTO favorites VALUES (7,'switches',11,1,1),(8,'switches',11,1,1),(7,'cams',11,1,1),(7,'switches',12,2,1)`,
		`INSERT INTO user_tile_layout VALUES (7,'switches','switch:11',1),(8,'switches','switch:11',1),(7,'switches','switch:12',2),
			(7,'switches','switch:011',3),(9,'switches','SWITCH:11',1),(7,'cams','cam:11',1),(8,'home','switches',1)`,
		`INSERT INTO push_settings VALUES ('switches',11)`,
		`INSERT INTO notification_jobs VALUES ('switches',11,'sent'), ('switches',11,'failed'), ('cams',11,'pending'),
			('switches',25,'pending'), ('switches',26,'sending'), ('switches',27,'unexpected')`,
	} {
		exec(stmt)
	}
	s := Store{DB: db}
	owner, guest, admin := Principal{UserID: 7, Role: "user"}, Principal{UserID: 8, Role: "user"}, Principal{UserID: 9, Role: "admin"}
	check := func(p Principal, id int64, want error) {
		t.Helper()
		if err := s.DeleteSwitch(ctx, p, id); !errors.Is(err, want) {
			t.Fatalf("delete %d: got %v, want %v", id, err, want)
		}
	}
	count := func(query string, want int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %d, want %d (%v)", query, got, want, err)
		}
	}
	check(guest, 11, ErrSwitchNotFound)
	check(guest, 13, ErrSwitchNotManageable)
	check(guest, 16, ErrSwitchNotFound) // A connection grant does not confer write visibility.
	check(admin, 16, ErrSwitchSynced)
	for _, id := range []int64{13, 14, 15, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27} {
		check(owner, id, ErrSwitchDeleteLocked)
	}
	count(`SELECT COUNT(*) FROM switches WHERE id IN (14,15)`, 2)
	exec(`CREATE TRIGGER reject_switch_delete BEFORE DELETE ON switches FOR EACH ROW
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture rollback'`)
	if err := s.DeleteSwitch(ctx, owner, 11); err == nil {
		t.Fatal("expected final delete failure")
	}
	count(`SELECT COUNT(*) FROM invitations WHERE device_type = 'switches' AND device_id = 11`, 1)
	count(`SELECT COUNT(*) FROM user_tile_layout WHERE area = 'switches' AND CAST(tile_key AS BINARY) = 'switch:11'`, 2)
	exec(`DROP TRIGGER reject_switch_delete`)
	if results, err := s.DeleteSwitches(ctx, owner, []int64{11, 14, 12}, false); !errors.Is(err, ErrSwitchDeleteLocked) || results != nil {
		t.Fatalf("atomic delete: %v, %v", results, err)
	}
	count(`SELECT COUNT(*) FROM switches WHERE id IN (11,12,14,15)`, 4)
	count(`SELECT COUNT(*) FROM invitations WHERE device_type = 'switches' AND device_id = 11`, 1)
	count(`SELECT COUNT(*) FROM favorites WHERE device_type = 'switches' AND device_id = 11`, 2)
	results, err := s.DeleteSwitches(ctx, owner, []int64{16, 11, 14, 25, 99}, true)
	if err != nil || !slices.Equal(results, []error{ErrSwitchSynced, nil, ErrSwitchDeleteLocked, ErrSwitchDeleteLocked, ErrSwitchNotFound}) {
		t.Fatalf("partial delete: %v, %v", results, err)
	}
	count(`SELECT COUNT(*) FROM switches WHERE id IN (14,15,16,25)`, 4)
	check(owner, 11, ErrSwitchNotFound)
	for query, want := range map[string]int{
		`SELECT COUNT(*) FROM switches`:          16,
		`SELECT COUNT(*) FROM invitations`:       3,
		`SELECT COUNT(*) FROM sharings`:          2,
		`SELECT COUNT(*) FROM favorites`:         2,
		`SELECT COUNT(*) FROM user_tile_layout`:  5,
		`SELECT COUNT(*) FROM push_settings`:     1,
		`SELECT COUNT(*) FROM notification_jobs`: 6,
	} {
		count(query, want)
	}
	check(admin, 12, nil)
	if _, _, err := s.AddFavorite(ctx, admin, "switches", 12, 100); !errors.Is(err, ErrFavoriteDeviceUnavailable) {
		t.Fatalf("deleted switch could be favorited: %v", err)
	}
	if err := s.PutTileLayout(ctx, admin, "switches", []string{"switch:12"}); !errors.Is(err, ErrTileUnavailable) {
		t.Fatalf("deleted switch could be placed in a layout: %v", err)
	}
}
