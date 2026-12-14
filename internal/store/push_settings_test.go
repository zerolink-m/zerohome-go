package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

type pushSettingsScript struct{ *script }

func (s pushSettingsScript) Connect(context.Context) (driver.Conn, error) { return s, nil }

func (s pushSettingsScript) BeginTx(_ context.Context, opt driver.TxOptions) (driver.Tx, error) {
	if opt.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		s.t.Fatalf("unexpected isolation %d", opt.Isolation)
	}
	return s, s.next("begin", "", nil).err
}

func TestPushSettingsTransaction(t *testing.T) {
	const now = int64(200)
	const uid = int64(5)
	const deviceID = int64(2)
	keys := func(device string) []any { return []any{uid, device, deviceID} }
	owner := func(device string, id int64) step {
		query := pushCameraOwnerSQL
		if device == "switches" {
			query = pushSwitchOwnerSQL
		}
		return step{kind: "query", query: query, args: []any{deviceID}, data: [][]driver.Value{{id}}}
	}
	invited := func(device string, allowed bool) step {
		return step{kind: "query", query: pushInvitationSQL, args: keys(device), data: [][]driver.Value{{allowed}}}
	}
	selectRow := func(device string, online, created, updated int64) step {
		return step{kind: "query", query: selectPushSettingsSQL, args: keys(device), data: [][]driver.Value{{
			int64(20), uid, device, deviceID, int64(1), int64(0), float64(float32(0.6)), 0.02,
			int64(1), int64(1), int64(1), int64(1), int64(1), int64(1), online, int64(1), created, updated,
		}}}
	}
	insert := func(device string) step {
		return step{kind: "exec", query: insertPushSettingsSQL, args: append(keys(device), now, now), affected: 1}
	}
	update := func(device string) step {
		return step{kind: "exec", query: updatePushSettingsSQL, args: append([]any{
			int64(1), int64(0), float64(float32(0.6)), 0.02, int64(1), int64(1), int64(1), int64(1), int64(1), int64(1), int64(0), int64(1), now,
		}, keys(device)...), affected: 1}
	}
	commit, rollback := step{kind: "commit"}, step{kind: "rollback"}
	failedWrite := update("cams")
	failedWrite.err = errors.New("unsafe diagnostic")
	for _, tc := range []struct {
		name, device, role string
		patch              PushSettingsPatch
		steps              []step
		changed            bool
		online             int
		updated            int64
		err                error
	}{
		{"owner creates defaults", "cams", "user", nil, []step{
			owner("cams", uid), {kind: "query", query: selectPushSettingsSQL, args: keys("cams")}, insert("cams"), selectRow("cams", 1, now, now), commit,
		}, false, 1, now, nil},
		{"first patch creates and updates one row", "cams", "user", PushSettingsPatch{"notify_online": 0}, []step{
			owner("cams", uid), {kind: "query", query: selectPushSettingsSQL, args: keys("cams")}, insert("cams"), selectRow("cams", 1, now, now),
			update("cams"), selectRow("cams", 0, now, now), commit,
		}, true, 0, now, nil},
		{"accepted invitee patches own preferences", "switches", "user", PushSettingsPatch{"notify_online": 0}, []step{
			owner("switches", 7), invited("switches", true), selectRow("switches", 1, 100, 100), update("switches"), selectRow("switches", 0, 100, now), commit,
		}, true, 0, now, nil},
		{"admin reads their own row", "cams", "admin", nil, []step{
			owner("cams", 7), selectRow("cams", 1, 100, 100), commit,
		}, false, 1, 100, nil},
		{"patch with unchanged threshold preserves timestamp", "switches", "user", PushSettingsPatch{"motion_min_confidence": 0.6}, []step{
			owner("switches", uid), selectRow("switches", 1, 100, 100), commit,
		}, false, 1, 100, nil},
		{"denied user cannot create", "cams", "user", nil, []step{owner("cams", 7), invited("cams", false), rollback}, false, 0, 0, ErrForbidden},
		{"missing device", "switches", "admin", nil, []step{{kind: "query", query: pushSwitchOwnerSQL, args: []any{deviceID}}, rollback}, false, 0, 0, ErrPushDeviceNotFound},
		{"write failure is sanitized and rolled back", "cams", "user", PushSettingsPatch{"notify_online": 0}, []step{
			owner("cams", uid), selectRow("cams", 1, 100, 100), failedWrite, rollback,
		}, false, 0, 0, errPushSettingsStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &script{t: t, steps: append([]step{{kind: "begin"}}, tc.steps...)}
			db := sql.OpenDB(pushSettingsScript{script})
			defer db.Close()
			got, changed, err := (Store{DB: db}).GetOrPatchPushSettings(context.Background(), Principal{UserID: uid, Role: tc.role}, tc.device, deviceID, tc.patch, time.Unix(now, 0))
			if len(script.steps) != 0 || err != tc.err || changed != tc.changed || got.NotifyOnline != tc.online || got.UpdatedAt != tc.updated {
				t.Fatalf("got (%+v, %v, %v), pending SQL steps: %d", got, changed, err, len(script.steps))
			}
			if err == nil && (got.UserID != uid || got.DeviceID != deviceID || got.DeviceType != tc.device || got.ID != 20 || got.Enabled != 1 || got.NotifyStateChange != 1) {
				t.Fatalf("unexpected stored settings: %+v", got)
			}
		})
	}
}

// This integration test uses only per-connection TEMPORARY tables; the DSN
// must point to a dedicated scratch database with no application traffic.
func TestPushSettingsMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against MySQL")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid test DSN")
	}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	testPushSettingsMySQL(t, ctx, db)
}

func testPushSettingsMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY, email VARCHAR(255) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TEMPORARY TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT, password VARCHAR(255)) ENGINE=InnoDB`,
		`CREATE TEMPORARY TABLE switches (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT) ENGINE=InnoDB`,
		`CREATE TEMPORARY TABLE invitations (device_type ENUM('cams','switches','connections'), device_id INT,
			status ENUM('pending','accepted'), email VARCHAR(255), recipient_id INT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TEMPORARY TABLE push_settings (id BIGINT PRIMARY KEY AUTO_INCREMENT, user_id INT NOT NULL,
			device_type ENUM('cams','switches') NOT NULL, device_id INT NOT NULL,
			enabled SMALLINT NOT NULL DEFAULT 1, motion_detection_enabled SMALLINT NOT NULL DEFAULT 0,
			motion_min_confidence FLOAT NOT NULL DEFAULT 0.6, motion_min_object_size FLOAT NOT NULL DEFAULT 0.02,
			motion_detect_person SMALLINT NOT NULL DEFAULT 1, motion_detect_dog SMALLINT NOT NULL DEFAULT 1,
			motion_detect_cat SMALLINT NOT NULL DEFAULT 1, motion_detect_car SMALLINT NOT NULL DEFAULT 1,
			motion_license_plate_ocr SMALLINT NOT NULL DEFAULT 1, notify_offline SMALLINT NOT NULL DEFAULT 1,
			notify_online SMALLINT NOT NULL DEFAULT 1, notify_state_change SMALLINT NOT NULL DEFAULT 1,
			created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, UNIQUE KEY unique_user_device (user_id, device_type, device_id)) ENGINE=InnoDB`,
		`INSERT INTO users VALUES (1,'owner@example.test'),(2,'guest@example.test'),(3,'güest@example.test'),(4,'admin@example.test')`,
		`INSERT INTO cams VALUES (10,1,0,'not-a-real-credential'),(11,1,1,'not-a-real-credential')`,
		`INSERT INTO switches VALUES (10,1,0),(11,1,1)`,
		`INSERT INTO invitations VALUES ('cams',10,'accepted','GUEST@example.test',2),('cams',11,'accepted','guest@example.test',3),
			('switches',10,'accepted','GUEST@example.test',NULL),('switches',11,'pending','guest@example.test',2),
			('connections',11,'accepted','guest@example.test',2)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("creating temporary fixture: %v", err)
		}
	}
	s := Store{DB: db}
	get := func(uid int64, role, device string, id int64, patch PushSettingsPatch, ts int64) (PushSettings, bool, error) {
		return s.GetOrPatchPushSettings(ctx, Principal{UserID: uid, Role: role}, device, id, patch, time.Unix(ts, 0))
	}
	for _, device := range []string{"cams", "switches"} {
		// Matching bound and legacy grants both apply to disabled devices.
		guest, changed, err := get(2, "user", device, 10, nil, 100)
		if err != nil || changed || guest.UserID != 2 || guest.CreatedAt != 100 || guest.UpdatedAt != 100 ||
			guest.NotifyOnline != 1 || guest.MotionDetectionEnabled != 0 || math.Abs(guest.MotionMinConfidence-0.6) > 1e-6 {
			t.Fatalf("unexpected %s invitee defaults: %+v, changed=%v, err=%v", device, guest, changed, err)
		}
		patch := PushSettingsPatch{"motion_detection_enabled": 1, "motion_min_confidence": 0.3, "notify_online": 0}
		updated, changed, err := get(2, "user", device, 10, patch, 200)
		if err != nil || !changed || updated.ID != guest.ID || updated.UpdatedAt != 200 || updated.CreatedAt != 100 ||
			updated.NotifyOnline != 0 || updated.NotifyOffline != 1 || updated.MotionDetectionEnabled != 1 {
			t.Fatalf("unexpected %s patch: %+v, changed=%v, err=%v", device, updated, changed, err)
		}
		again, changed, err := get(2, "user", device, 10, patch, 300)
		if err != nil || changed || again != updated {
			t.Fatalf("unexpected %s repeated patch: %+v, changed=%v, err=%v", device, again, changed, err)
		}
		for _, p := range []Principal{{UserID: 1, Role: "user"}, {UserID: 4, Role: "admin"}} {
			own, changed, err := get(p.UserID, p.Role, device, 10, nil, 300)
			if err != nil || changed || own.UserID != p.UserID || own.ID == guest.ID || own.NotifyOnline != 1 {
				t.Fatalf("expected isolated %s defaults for caller: %+v, %v, %v", device, own, changed, err)
			}
		}
		if _, _, err := get(3, "user", device, 10, nil, 400); err != ErrForbidden {
			t.Fatalf("accent/recipient mismatch yielded %v for %s", err, device)
		}
		if _, _, err := get(2, "user", device, 11, patch, 400); err != ErrForbidden {
			t.Fatalf("mismatched, connection or pending invitation yielded %v for %s", err, device)
		}
		// A saved preference must not confer access after the grant is rebound.
		mysqlExec(t, db, `UPDATE invitations SET recipient_id=3 WHERE device_type=? AND device_id=10`, device)
		for _, denied := range []PushSettingsPatch{nil, {"notify_online": 1}} {
			if got, changed, err := get(2, "user", device, 10, denied, 400); err != ErrForbidden || changed || got != (PushSettings{}) {
				t.Fatalf("rebound %s grant: %+v, changed=%v, err=%v", device, got, changed, err)
			}
		}
		mysqlExec(t, db, `UPDATE invitations SET recipient_id=2 WHERE device_type=? AND device_id=10`, device)
		if got, changed, err := get(2, "user", device, 10, nil, 500); err != nil || changed || got != updated {
			t.Fatalf("restored %s grant: %+v, changed=%v, err=%v", device, got, changed, err)
		}
		if _, _, err := get(4, "admin", device, 99, nil, 400); err != ErrPushDeviceNotFound {
			t.Fatalf("missing %s yielded %v", device, err)
		}
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM push_settings`).Scan(&count); err != nil || count != 6 {
		t.Fatalf("unexpected number of preferences: %d, %v", count, err)
	}
}

func TestPushSettingsRejectInvalidStoreArguments(t *testing.T) {
	s := Store{}
	p := Principal{UserID: 1, Role: "user"}
	for _, tc := range []struct {
		p          Principal
		deviceType string
		patch      PushSettingsPatch
		want       error
	}{
		{Principal{}, "cams", nil, ErrForbidden},
		{p, "not-a-device", nil, ErrPushDeviceNotFound},
		{p, "cams", PushSettingsPatch{"user_id": 0}, ErrInvalidPushSettingsPatch},
		{p, "cams", PushSettingsPatch{"motion_min_object_size": math.NaN()}, ErrInvalidPushSettingsPatch},
		{p, "cams", PushSettingsPatch{"motion_min_confidence": math.Inf(1)}, ErrInvalidPushSettingsPatch},
		{p, "switches", PushSettingsPatch{"enabled": 0.5}, ErrInvalidPushSettingsPatch},
		{p, "switches", PushSettingsPatch{"motion_min_confidence": -1}, ErrInvalidPushSettingsPatch},
		{p, "switches", PushSettingsPatch{"motion_min_confidence": 0.5}, ErrNoDB},
	} {
		if _, _, err := s.GetOrPatchPushSettings(context.Background(), tc.p, tc.deviceType, 1, tc.patch, time.Time{}); err != tc.want {
			t.Errorf("patch %v: got %v, want %v", tc.patch, err, tc.want)
		}
	}
}
