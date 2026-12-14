package store

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test ./internal/store -run '^TestPrivateMySQL$' -count=1
// No DSNs: all fixtures live in a new, socket-only server under TMPDIR.
func TestPrivateMySQL(t *testing.T) {
	binary := os.Getenv("ZEROHOME_STORE_TEST_MYSQLD")
	if binary == "" {
		t.Skip("set ZEROHOME_STORE_TEST_MYSQLD to the absolute path of a local MySQL 8 server")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected an absolute mysqld path")
	}
	dir := t.TempDir()
	socket := filepath.Join(dir, "s")
	args := []string{"--no-defaults", "--skip-networking", "--mysqlx=OFF", "--skip-log-bin", "--secure-file-priv=NULL",
		"--datadir=" + filepath.Join(dir, "data"), "--tmpdir=" + dir, "--socket=" + socket, "--pid-file=" + filepath.Join(dir, "mysql.pid")}
	if os.Geteuid() == 0 {
		args = append(args, "--user=root")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	init := exec.CommandContext(ctx, binary, append(args, "--initialize-insecure")...)
	init.Dir = dir
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initialize mysqld: %v\n%s", err, output)
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Stderr = dir, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if exitErr != nil {
				t.Errorf("mysqld: %v", exitErr)
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("mysqld shutdown timed out")
		}
	})
	open := func(t *testing.T, schema string) *sql.DB {
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", socket, schema
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(connector)
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open(t, "")
	for admin.PingContext(ctx) != nil {
		select {
		case <-done:
			t.Fatalf("mysqld exited during startup: %v", exitErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	var isolated bool
	if err := admin.QueryRowContext(ctx, `SELECT @@skip_networking AND @@socket = ? AND @@datadir = ?`, socket, filepath.Join(dir, "data")+"/").Scan(&isolated); err != nil || !isolated {
		t.Fatalf("cannot verify private server: %v", err)
	}
	t.Run("cluster_lease", func(t *testing.T) {
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
		t.Setenv("ZEROHOME_LEASE_TEST_MYSQL_DSN", cfg.FormatDSN())
		TestClusterLeaseMySQL(t)
	})
	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *sql.DB)
	}{
		{"camera_patch", testCameraPatchMySQL},
		{"switch_patch", testSwitchPatchMySQL},
		{"connection_create", testCreateDisabledConnectionMySQL},
		{"connection_patch", testConnectionPatchMySQL},
		{"connection_delete", testConnectionDeleteMySQL},
		{"user_delete", testDeleteUserMySQL},
		{"user_grant_email", testUserGrantEmailMySQL},
		{"switch_read", testSwitchReadsMySQL},
		{"session_cleanup", testSessionCleanupMySQL},
		{"tuya_events", testTuyaEventsMySQL},
		{"tuya_local_refresh", testTuyaLocalRefreshMySQL},
		{"tuya_sync_events", testTuyaSyncEventsMySQL},
		{"connection_sync", testConnectionSyncMySQL},
		{"switch_create", testSwitchCreateMySQL},
		{"camera_delete_bulk", testCameraDeleteBulkMySQL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if _, err := admin.ExecContext(ctx, `CREATE DATABASE `+tc.name+` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`); err != nil {
				t.Fatal(err)
			}
			tc.run(t, ctx, open(t, tc.name))
		})
	}
}

func mysqlExec(t *testing.T, db *sql.DB, stmt string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), stmt, args...); err != nil {
		t.Fatal(err)
	}
}

func mysqlWant(t *testing.T, db *sql.DB, query string, want string) {
	t.Helper()
	var got string
	if err := db.QueryRowContext(t.Context(), query).Scan(&got); err != nil || got != want {
		t.Fatalf("%s: got %q, want %q (%v)", query, got, want, err)
	}
}

func testCameraPatchMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	// Reuse the account, invitation and resource fixtures for both device types.
	setupSwitchMySQL(t, ctx, db)
	mysqlExec(t, db, `ALTER TABLE users ADD allowrecord SMALLINT NOT NULL DEFAULT 0`)
	mysqlExec(t, db, `CREATE TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, connection_resource_id INT, name VARCHAR(255),
		enabled SMALLINT DEFAULT 1, notify SMALLINT DEFAULT 1, record SMALLINT DEFAULT 1, record_type VARCHAR(32), record_metadata JSON,
		onvif_enabled SMALLINT DEFAULT 1, onvif_snapshot_enabled SMALLINT DEFAULT 1, onvif_ptz_enabled SMALLINT DEFAULT 1,
		protocol VARCHAR(32), address VARCHAR(255), port INT DEFAULT 554, path VARCHAR(255) DEFAULT '',
		username VARCHAR(255) DEFAULT '', password VARCHAR(255) DEFAULT '', control_protocol VARCHAR(32), control_address VARCHAR(255),
		control_port INT, control_username VARCHAR(255), control_password VARCHAR(255), last_used BIGINT, last_used_by INT,
		last_watched BIGINT, last_watched_by INT, updated_at BIGINT DEFAULT 20, added_at BIGINT DEFAULT 10)`)
	mysqlExec(t, db, `INSERT INTO cams (id,owner,connection_resource_id,name) VALUES
		(1,1,NULL,'first'),(2,1,NULL,'second'),(3,1,4,'imported'),(4,4,NULL,'invited'),(5,4,NULL,'hidden')`)
	mysqlExec(t, db, `INSERT INTO invitations VALUES (8,'cams',4,'OWNER@example.invalid','accepted',1)`)
	s := Store{DB: db}
	owner := Principal{UserID: 1, Role: "user"}
	name := "new name"
	now := time.Unix(99, 0)
	edits := []CameraPatchItem{
		{ID: 1, Patch: CameraPatch{Name: &name, Disable: true, DisableNotification: true}},
		{ID: 2, Patch: CameraPatch{DisableRecording: true, DisableONVIF: true, DisableONVIFSnapshot: true, DisableONVIFPTZ: true}},
		{ID: 3, Patch: CameraPatch{Disable: true}}, {ID: 4, Patch: CameraPatch{Disable: true}}, {ID: 5, Patch: CameraPatch{Disable: true}},
	}
	const original = `SELECT COUNT(*) FROM cams WHERE enabled=1 AND notify=1 AND record=1 AND updated_at=20`
	if got, err := s.PatchCameras(ctx, owner, edits, false, now); err != ErrCameraRecordingNotAllowed || got != nil {
		t.Fatalf("record permission: %+v, %v", got, err)
	}
	mysqlWant(t, db, original, "5")
	mysqlExec(t, db, `UPDATE users SET allowrecord=1 WHERE id=1`)
	mysqlExec(t, db, `CREATE TRIGGER reject_second BEFORE UPDATE ON cams FOR EACH ROW BEGIN IF OLD.id=2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'; END IF; END`)
	if got, err := s.PatchCameras(ctx, owner, edits, true, now); err == nil || got != nil || !strings.Contains(err.Error(), "rollback") {
		t.Fatalf("expected second SQL write to fail: %+v, %v", got, err)
	}
	mysqlWant(t, db, original, "5")
	mysqlExec(t, db, `DROP TRIGGER reject_second`)
	got, err := s.PatchCameras(ctx, owner, edits, true, now)
	if err != nil || len(got) != 5 || !got[0].Changed || got[0].Camera.Name != name || got[0].Camera.Enabled != 0 || got[0].Camera.CameraOwnerMetadata == nil || got[0].Camera.Notify != 0 ||
		!got[1].Changed || got[1].Camera.Record != 0 || got[1].Camera.ONVIFEnabled != 0 || got[1].Camera.ONVIFSnapshotEnabled != 0 || got[1].Camera.ONVIFPTZEnabled != 0 ||
		got[2].Err != ErrImportedCameraReadOnly || got[3].Err != ErrCameraNotManageable || got[4].Err != ErrCameraNotFound {
		t.Fatalf("partial camera patch: %+v, %v", got, err)
	}
	mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM cams WHERE updated_at=99`, "1,2")
}

func testSwitchPatchMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	setupSwitchMySQL(t, ctx, db)
	mysqlExec(t, db, `UPDATE switches SET notify=1 WHERE id=10`)
	s := Store{DB: db}
	owner := Principal{UserID: 1, Role: "user"}
	guest := Principal{UserID: 2, Role: "user"}
	name := "new name"
	now := time.Unix(99, 0)
	edits := []SwitchEdit{
		{ID: 10, Patch: SwitchPatch{Name: &name, Disable: true, DisableNotification: true}},
		{ID: 30, Patch: SwitchPatch{Disable: true}},
		{ID: 50, Patch: SwitchPatch{Disable: true}},
		{ID: 11, Patch: SwitchPatch{Name: &name}},
	}
	if got, err := s.PatchSwitches(ctx, guest, edits, true, now); err != nil || len(got) != 4 || got[0].Err != ErrSwitchNotManageable || got[1].Err != ErrSwitchNotFound || got[2].Err != ErrSwitchNotFound || got[3].Err != ErrSwitchNotFound {
		t.Fatalf("guest switch scope: %+v, %v", got, err)
	}
	const original = `SELECT COUNT(*) FROM switches WHERE id=10 AND enabled=1 AND notify=1 AND name='direct' AND updated_at=20`
	if got, err := s.PatchSwitches(ctx, owner, edits, false, now); err != ErrSwitchSynced || got != nil {
		t.Fatalf("synced switch: %+v, %v", got, err)
	}
	mysqlWant(t, db, original, "1")
	mysqlExec(t, db, `UPDATE switches SET control_metadata='[]' WHERE id=11`)
	if got, err := s.PatchSwitches(ctx, owner, edits, true, now); err != Error("invalid stored switch metadata") || got != nil {
		t.Fatalf("projection failure: %+v, %v", got, err)
	}
	mysqlWant(t, db, original, "1")
	mysqlWant(t, db, `SELECT name FROM switches WHERE id=11 AND updated_at=20`, "disabled")
	mysqlExec(t, db, `UPDATE switches SET control_metadata=NULL WHERE id=11`)
	got, err := s.PatchSwitches(ctx, owner, edits, true, now)
	if err != nil || len(got) != 4 || !got[0].Changed || got[0].Switch.Name != name || got[0].Switch.Enabled != 0 || got[0].Switch.Notify == nil || *got[0].Switch.Notify != 0 ||
		got[1].Err != ErrSwitchSynced || got[2].Err != ErrSwitchNotFound || !got[3].Changed || got[3].Switch.ID != 11 {
		t.Fatalf("partial switch patch: %+v, %v", got, err)
	}
	mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM switches WHERE updated_at=99`, "10,11")
}

func testSessionCleanupMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	mysqlExec(t, db, "CREATE TABLE global_settings (`key` VARCHAR(64) PRIMARY KEY, value JSON NOT NULL)")
	mysqlExec(t, db, `CREATE TABLE sessions (id INT PRIMARY KEY, last_seen BIGINT NOT NULL)`)
	mysqlExec(t, db, `INSERT INTO sessions WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id < 502)
		SELECT id, CASE id WHEN 502 THEN 99 WHEN 501 THEN 101 ELSE 100 END FROM seq`)
	s := Store{DB: db}
	pass := func(want string) {
		t.Helper()
		if err := s.CleanupExpiredSessions(ctx, time.Unix(100, 0).Add(30*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		mysqlWant(t, db, `SELECT CONCAT(COUNT(*),':',MIN(id),':',MAX(id)) FROM sessions`, want)
	}
	mysqlExec(t, db, `INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','true'), ('SESSION_CLEANUP_ENABLED','true')`)
	pass("502:1:502")
	mysqlExec(t, db, "UPDATE global_settings SET value='false' WHERE `key`='CLUSTER_ENABLED'")
	mysqlExec(t, db, "UPDATE global_settings SET value=JSON_QUOTE('true') WHERE `key`='SESSION_CLEANUP_ENABLED'")
	pass("502:1:502")
	mysqlExec(t, db, "UPDATE global_settings SET value='true' WHERE `key`='SESSION_CLEANUP_ENABLED'")
	pass("2:500:501")
	pass("1:501:501")
}

func testTuyaEventsMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	// Legacy projects have no credential row, but the lookup still joins this table.
	mysqlExec(t, db, `CREATE TABLE connection_credentials (connection_id INT PRIMARY KEY, credentials JSON NOT NULL, updated_at BIGINT NOT NULL)`)
	mysqlExec(t, db, `CREATE TABLE connections (id INT PRIMARY KEY, uid INT NOT NULL, enabled SMALLINT, provider VARCHAR(32), meta JSON)`)
	mysqlExec(t, db, `CREATE TABLE switches (id INT PRIMARY KEY, owner INT, connection_id INT, enabled SMALLINT DEFAULT 1,
		added_by ENUM('user','auto') DEFAULT 'auto', control_protocol VARCHAR(32) DEFAULT 'tuya_cloud', external_id VARCHAR(64),
		is_main SMALLINT, parent INT, external_switch_channel VARCHAR(32), state SMALLINT DEFAULT 0, state_updated_at BIGINT DEFAULT 100,
		notify SMALLINT DEFAULT 1, name VARCHAR(255) DEFAULT 'Lamp', control_metadata JSON)`)
	mysqlExec(t, db, `CREATE TABLE notification_jobs (id BIGINT PRIMARY KEY AUTO_INCREMENT, kind VARCHAR(32), device_type VARCHAR(16),
		device_id INT, message TEXT, photo_key VARCHAR(255), payload JSON, state VARCHAR(16), attempts INT, available_at BIGINT,
		claimed_by VARCHAR(255), claimed_generation BIGINT, created_at BIGINT, updated_at BIGINT)`)
	mysqlExec(t, db, `INSERT INTO connections VALUES (7,8,1,'tuya_cloud',?),(9,8,1,'tuya_cloud',?)`, tuyaMeta, tuyaMeta)
	const prefix = `{` + tuyaProject + `,"device_id":"Dev",`
	const master = prefix + `"dp_codes":["switch_1"]}`
	const child = prefix + `"dp_code":"switch_1"}`
	mysqlExec(t, db, `INSERT INTO switches (id,owner,connection_id,external_id,is_main,parent,external_switch_channel,control_metadata) VALUES
		(10,8,7,'Dev',1,NULL,NULL,?),(11,8,7,'Dev',0,10,'switch_1',?),
		(12,8,9,'Dev',1,NULL,NULL,?),(13,9,7,'Dev',1,NULL,NULL,?),(14,8,7,'dev',1,NULL,NULL,?)`, master, child, master, master, master)
	s := Store{DB: db}
	apply := func(raw string, want int, wantErr error) {
		t.Helper()
		if got, err := applyTuyaFixture(s, raw); got != want || err != wantErr {
			t.Fatalf("changes %d, error %v; want %d, %v", got, err, want, wantErr)
		}
	}
	mysqlExec(t, db, `UPDATE connections SET meta=JSON_SET(meta,'$.tuya_uid','User') WHERE id=7`)
	apply(tuyaOn, 0, nil)
	mysqlExec(t, db, `UPDATE connections SET meta=? WHERE id=7`, tuyaMeta)
	mysqlExec(t, db, `CREATE TRIGGER reject_master BEFORE INSERT ON notification_jobs FOR EACH ROW BEGIN IF NEW.device_id=10 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'; END IF; END`)
	apply(tuyaOn, 0, ErrTuyaEventDB)
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches WHERE state=0 AND state_updated_at=100`, "5")
	mysqlWant(t, db, `SELECT COUNT(*) FROM notification_jobs`, "0")
	mysqlExec(t, db, `DROP TRIGGER reject_master`)
	apply(tuyaOn, 2, nil)
	apply(tuyaOn, 0, nil)
	mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM switches WHERE state=1 AND state_updated_at=120`, "10,11")
	apply(tuyaOff, 2, nil)
	apply(tuyaOn, 0, nil)
	mysqlWant(t, db, `SELECT GROUP_CONCAT(state_updated_at ORDER BY id) FROM switches WHERE state=0`, "140,140,100,100,100")
	mysqlWant(t, db, `SELECT GROUP_CONCAT(device_id ORDER BY id) FROM notification_jobs WHERE state='pending' AND kind='tuya' AND payload->>'$.filter'='notify_state_change'`, "11,10,11,10")
}
