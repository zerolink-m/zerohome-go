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
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestDeleteCameraTransaction(t *testing.T) {
	owner := Principal{UserID: 7, Role: "user"}
	guest := Principal{UserID: 8, Role: "user"}
	admin := Principal{UserID: 9, Role: "admin"}
	const id int64 = 11
	lock := func(p Principal, row ...driver.Value) step {
		query := lockCameraForDelete
		var args []any
		if p.Role != "admin" {
			query += cameraPatchGrant
			args = append(args, p.UserID, p.UserID)
		}
		q := step{kind: "query", query: query + ` AND cam.id = ? FOR UPDATE`, args: append(args, id)}
		if len(row) != 0 {
			q.data = [][]driver.Value{row}
		}
		return q
	}
	const off = int64(0)
	quiet := []driver.Value{owner.UserID, nil, off, off, off, off, off, off, false, false}
	with := func(p Principal, column int, value driver.Value) step {
		row := append([]driver.Value(nil), quiet...)
		row[column] = value
		return lock(p, row...)
	}
	setting := func(key string, raw string) step {
		q := step{kind: "query", query: "SELECT `key`, value FROM global_settings WHERE `key` = ? FOR UPDATE", args: []any{key}}
		if raw != "" {
			q.data = [][]driver.Value{{key, []byte(raw)}}
		}
		return q
	}
	settings := []step{setting("CLUSTER_ENABLED", "false"), setting("HLS_ENABLED", ""), setting("INGEST_ENABLED", ""), setting("WEBRTC_ENABLED", "false")}
	guard := func(query string) step {
		return step{kind: "query", query: query, args: []any{id}}
	}
	guards := []step{
		guard(`SELECT 1 FROM assignments WHERE resource_id = ? LIMIT 1 FOR UPDATE`),
		guard(`SELECT 1 FROM motion_events WHERE cam_id = ? LIMIT 1 FOR UPDATE`),
		guard(`SELECT 1 FROM push_settings WHERE device_type = 'cams' AND device_id = ? AND motion_detection_enabled <> 0 LIMIT 1 FOR UPDATE`),
		guard(`SELECT 1 FROM notification_jobs WHERE device_type = 'cams' AND device_id = ?
 AND (CAST(state AS BINARY) NOT IN ('sent', 'failed') OR photo_key IS NOT NULL
      OR JSON_CONTAINS_PATH(payload, 'one', '$.photo_jpeg_b64')) LIMIT 1 FOR UPDATE`),
	}
	writes := []step{
		{kind: "exec", query: `DELETE FROM invitations WHERE device_type = 'cams' AND device_id = ?`, args: []any{id}, affected: 2},
		{kind: "exec", query: `DELETE FROM sharings WHERE device_type = 'cams' AND device_id = ?`, args: []any{id}},
		{kind: "exec", query: `DELETE FROM favorites WHERE device_type = 'cams' AND device_id = ?`, args: []any{id}, affected: 3},
		{kind: "exec", query: `DELETE FROM user_tile_layout WHERE area = 'cams' AND tile_key = ?`, args: []any{"cam:11"}, affected: 2},
		{kind: "exec", query: `DELETE FROM cams WHERE id = ? AND owner = ? AND connection_resource_id IS NULL`, args: []any{id, owner.UserID}, affected: 1},
	}
	begin, commit, rollback := step{kind: "begin"}, step{kind: "commit"}, step{kind: "rollback"}
	failure := errors.New("synthetic database failure")
	run := func(name string, p Principal, want error, sequences ...[]step) {
		t.Run(name, func(t *testing.T) {
			steps := []step{begin}
			for _, sequence := range sequences {
				steps = append(steps, sequence...)
			}
			if err := testStore(t, steps...).DeleteCamera(context.Background(), p, id); !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
	for _, p := range []Principal{owner, admin} {
		run(p.Role+" commits only pinned cascade", p, nil, []step{lock(p, quiet...)}, settings, guards, writes, []step{commit})
	}
	run("missing or invisible", owner, ErrCameraNotFound, []step{lock(owner), rollback})
	run("direct guest denied before blockers", guest, ErrCameraNotManageable, []step{with(guest, 2, int64(1)), rollback})
	run("owner cannot delete imported", owner, ErrImportedCameraDeleteViaConnection, []step{with(owner, 1, int64(99)), rollback})
	run("admin cannot delete imported", admin, ErrImportedCameraDeleteViaConnection, []step{with(admin, 1, int64(99)), rollback})
	for i, name := range []string{"enabled", "notify", "record", "ONVIF", "ONVIF snapshot", "ONVIF PTZ"} {
		run(name+" active", owner, ErrCameraDeleteLocked, []step{with(owner, i+2, int64(1)), rollback})
	}
	run("record flag off but recording configured", owner, ErrCameraDeleteLocked, []step{with(owner, 8, true), rollback})
	run("unsupported protocol", owner, ErrCameraDeleteLocked, []step{with(owner, 9, true), rollback})
	for i, key := range []string{"CLUSTER_ENABLED", "HLS_ENABLED", "INGEST_ENABLED", "WEBRTC_ENABLED"} {
		for _, value := range []string{"true", `"false"`} {
			run(key+"="+value+" blocks", owner, ErrCameraDeleteLocked, []step{lock(owner, quiet...)}, settings[:i], []step{setting(key, value), rollback})
		}
	}
	for i, name := range []string{"assignment", "motion history with photo", "active motion preference", "queued job or photo"} {
		blocked := guards[i]
		blocked.data = [][]driver.Value{{int64(1)}}
		run(name+" blocks", owner, ErrCameraDeleteLocked, []step{lock(owner, quiet...)}, settings, guards[:i], []step{blocked, rollback})
	}
	badGuard := guards[1]
	badGuard.err = failure
	run("unsupported schema fails closed", owner, failure, []step{lock(owner, quiet...)}, settings, guards[:1], []step{badGuard, rollback})
	badWrite := writes[3]
	badWrite.err = failure
	run("child delete error rolls back earlier writes", owner, failure, []step{lock(owner, quiet...)}, settings, guards, writes[:3], []step{badWrite, rollback})
	run("commit error", owner, failure, []step{lock(owner, quiet...)}, settings, guards, writes, []step{{kind: "commit", err: failure}})

	// Reuse the exact single-camera query and cascade expectations for ID 12.
	second := func(seq ...step) []step {
		out := append([]step(nil), seq...)
		for i, q := range out {
			out[i].args = append([]any(nil), q.args...)
			for j, v := range q.args {
				switch v {
				case id:
					out[i].args[j] = int64(12)
				case "cam:11":
					out[i].args[j] = "cam:12"
				}
			}
		}
		return out
	}
	batch := func(name string, partial bool, want map[int64]error, wantErr error, seq ...[]step) {
		t.Run("bulk/"+name, func(t *testing.T) {
			steps := []step{begin}
			for _, part := range seq {
				steps = append(steps, part...)
			}
			ids := []int64{12, 11}
			got, err := testStore(t, steps...).DeleteCameras(context.Background(), owner, ids, partial)
			if !errors.Is(err, wantErr) || !reflect.DeepEqual(got, want) || ids[0] != 12 {
				t.Fatalf("got %v, %v, ids %v", got, err, ids)
			}
		})
	}
	both := append([]step{lock(owner, quiet...)}, second(lock(owner, quiet...))...)
	batch("ordered locks and cascades", false, map[int64]error{11: nil, 12: nil}, nil, both, settings, guards, second(guards...), writes, second(writes...), []step{commit})
	denied := append([]step{lock(owner)}, second(with(owner, 1, int64(9)))...)
	batch("first request error", false, nil, ErrImportedCameraDeleteViaConnection, denied, []step{rollback})
	batch("nothing eligible", true, map[int64]error{11: ErrCameraNotFound, 12: ErrImportedCameraDeleteViaConnection}, nil, denied, []step{rollback})
	blocked := second(guards[:2]...)
	blocked[1].data = [][]driver.Value{{int64(1)}}
	batch("motion blocks atomic", false, nil, ErrCameraDeleteLocked, both, settings, guards, blocked, []step{rollback})
	batch("motion excluded partial", true, map[int64]error{11: nil, 12: ErrCameraDeleteLocked}, nil, both, settings, guards, blocked, writes, []step{commit})
	batch("global lock", true, map[int64]error{11: ErrCameraDeleteLocked, 12: ErrCameraDeleteLocked}, nil, both, []step{setting("CLUSTER_ENABLED", "true"), rollback})
	batch("guest excluded partial", true, map[int64]error{11: ErrCameraNotManageable, 12: nil}, nil, []step{with(owner, 0, guest.UserID), both[1]}, settings, second(guards...), second(writes...), []step{commit})
	batch("guard failure", true, nil, failure, both, settings, guards, second(guards[0], badGuard), []step{rollback})
	for _, partial := range []bool{false, true} {
		batch("late cascade failure", partial, nil, failure, both, settings, guards, second(guards...), writes, second(writes[0], writes[1], writes[2], badWrite), []step{rollback})
	}
}

func TestDeleteCameraRejectsInvalidScopeWithoutSQL(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	if err := s.DeleteCamera(ctx, Principal{UserID: 7, Role: "guest"}, 11); !errors.Is(err, ErrForbidden) {
		t.Fatalf("invalid actor: %v", err)
	}
	if _, err := s.DeleteCameras(ctx, Principal{UserID: 7, Role: "guest"}, []int64{11, 12}, true); !errors.Is(err, ErrForbidden) {
		t.Fatalf("invalid bulk actor: %v", err)
	}
	for _, ids := range [][]int64{nil, {11, 11}, make([]int64, MaxCameraCreateBulk+1)} {
		if _, err := s.DeleteCameras(ctx, Principal{UserID: 7, Role: "user"}, ids, true); err == nil {
			t.Fatalf("accepted invalid batch %v", ids)
		}
	}
	for _, id := range []int64{0, -1, math.MaxInt32 + 1} {
		if err := s.DeleteCamera(ctx, Principal{UserID: 7, Role: "user"}, id); !errors.Is(err, ErrCameraNotFound) {
			t.Fatalf("invalid ID %d: %v", id, err)
		}
	}
}

func TestDeleteCameraMySQL(t *testing.T) {
	socket := os.Getenv("ZEROHOME_CAMERA_DELETE_TEST_MYSQL_SOCKET")
	if socket == "" {
		t.Skip("requires an isolated socket-only MySQL instance")
	}
	dir := filepath.Dir(socket)
	if filepath.Dir(dir) != "/tmp" || !strings.HasPrefix(filepath.Base(dir), "zerohome-camera-delete-mysql.") || filepath.Base(socket) != "mysql.sock" {
		t.Fatal("requires a dedicated socket at /tmp/zerohome-camera-delete-mysql.*/mysql.sock")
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
		t.Fatal("requires a socket-only scratch MySQL server")
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	cfg.DBName = "zerohome_camera_delete_test_" + hex.EncodeToString(nonce[:])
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
	// Relevant columns and the motion FK from pinned migrations. Rows with
	// the same numeric ID in other device types must survive the cascade.
	for _, stmt := range []string{
		`CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(255))`,
		`CREATE TABLE connections (id INT PRIMARY KEY, enabled INT)`,
		`CREATE TABLE connection_resources (id INT PRIMARY KEY, connection_id INT, available INT)`,
		`CREATE TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, connection_resource_id INT, enabled INT NOT NULL DEFAULT 0,
			notify INT NOT NULL DEFAULT 0, record INT NOT NULL DEFAULT 0, onvif_enabled INT NOT NULL DEFAULT 0,
			onvif_snapshot_enabled INT NOT NULL DEFAULT 0, onvif_ptz_enabled INT NOT NULL DEFAULT 0,
			record_type VARCHAR(255), record_metadata JSON, protocol VARCHAR(255), control_protocol VARCHAR(255))`,
		"CREATE TABLE global_settings (`key` VARCHAR(64) PRIMARY KEY, value JSON NOT NULL)",
		`CREATE TABLE assignments (resource_id INT NOT NULL)`,
		`CREATE TABLE invitations (device_type VARCHAR(16), device_id INT, email VARCHAR(255), status VARCHAR(16), recipient_id INT)`,
		`CREATE TABLE sharings (device_type VARCHAR(16), device_id INT)`,
		`CREATE TABLE favorites (user_id INT, device_type VARCHAR(16), device_id INT)`,
		`CREATE TABLE user_tile_layout (user_id INT, area VARCHAR(16), tile_key VARCHAR(32))`,
		`CREATE TABLE push_settings (device_type VARCHAR(16), device_id INT, motion_detection_enabled INT NOT NULL)`,
		`CREATE TABLE motion_events (cam_id INT NOT NULL, photo_filename VARCHAR(255) NOT NULL, FOREIGN KEY (cam_id) REFERENCES cams(id) ON DELETE CASCADE)`,
		`CREATE TABLE notification_jobs (device_type VARCHAR(16), device_id INT, state VARCHAR(16) NOT NULL, photo_key VARCHAR(255), payload JSON)`,
		`INSERT INTO users VALUES (7, 'owner@example.test'), (8, 'guest@example.test')`,
		`INSERT INTO cams (id, owner, enabled, record_metadata, protocol) VALUES (11, 7, 0, 'null', 'rtsp'), (12, 7, 0, NULL, 'rtsp'), (13, 7, 1, NULL, 'rtsp')`,
		"INSERT INTO global_settings (`key`, value) VALUES ('CLUSTER_ENABLED', 'false')",
		`INSERT INTO invitations (device_type, device_id, email, status) VALUES ('cams', 11, 'guest@example.test', 'accepted'), ('switches', 11, 'owner@example.test', 'accepted'), ('cams', 12, 'owner@example.test', 'accepted'), ('cams', 13, 'GUEST@example.test', 'accepted')`,
		`INSERT INTO sharings VALUES ('cams', 11), ('switches', 11), ('cams', 12)`,
		`INSERT INTO favorites VALUES (7, 'cams', 11), (8, 'cams', 11), (7, 'switches', 11), (7, 'cams', 12)`,
		`INSERT INTO user_tile_layout VALUES (7, 'cams', 'cam:11'), (8, 'cams', 'cam:11'), (7, 'cams', 'cam:12'), (7, 'home', 'cams')`,
		`INSERT INTO push_settings VALUES ('cams', 11, 0)`,
		`INSERT INTO motion_events VALUES (12, 'fixture.jpg')`,
		`INSERT INTO notification_jobs VALUES ('cams', 11, 'sent', NULL, NULL), ('cams', 12, 'pending', 'motion/12/fixture.jpg', NULL)`,
	} {
		exec(stmt)
	}
	s := Store{DB: db}
	owner, guest := Principal{UserID: 7, Role: "user"}, Principal{UserID: 8, Role: "user"}
	check := func(p Principal, id int64, want error) {
		t.Helper()
		if err := s.DeleteCamera(ctx, p, id); !errors.Is(err, want) {
			t.Fatalf("delete %d: got %v, want %v", id, err, want)
		}
	}
	check(guest, 11, ErrCameraNotFound) // A disabled camera's direct grant does not confer visibility.
	check(guest, 13, ErrCameraNotManageable)
	check(owner, 12, ErrCameraDeleteLocked) // Would otherwise cascade the legacy photo row.
	exec(`DELETE FROM motion_events WHERE cam_id = 12`)
	check(owner, 12, ErrCameraDeleteLocked) // The queued job independently blocks deletion.
	exec(`UPDATE notification_jobs SET state = 'failed', photo_key = NULL, payload = '{"photo_jpeg_b64":"fixture"}' WHERE device_id = 12`)
	check(owner, 12, ErrCameraDeleteLocked) // An embedded photo also blocks a terminal job.
	exec(`CREATE TRIGGER reject_camera_delete BEFORE DELETE ON user_tile_layout FOR EACH ROW
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fixture rollback'`)
	if err := s.DeleteCamera(ctx, owner, 11); err == nil {
		t.Fatal("expected child-delete failure")
	}
	var invitations int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM invitations WHERE device_type = 'cams' AND device_id = 11`).Scan(&invitations); err != nil || invitations != 1 {
		t.Fatalf("earlier deletes did not roll back: invitations=%d, error=%v", invitations, err)
	}
	exec(`DROP TRIGGER reject_camera_delete`)
	check(owner, 11, nil)
	check(owner, 11, ErrCameraNotFound)
	for query, want := range map[string]int{
		`SELECT COUNT(*) FROM cams`:              2,
		`SELECT COUNT(*) FROM invitations`:       3,
		`SELECT COUNT(*) FROM sharings`:          2,
		`SELECT COUNT(*) FROM favorites`:         2,
		`SELECT COUNT(*) FROM user_tile_layout`:  2,
		`SELECT COUNT(*) FROM push_settings`:     1,
		`SELECT COUNT(*) FROM notification_jobs`: 2,
	} {
		var got int
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %d, want %d (%v)", query, got, want, err)
		}
	}
}
