package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/providers/tuya"
)

func privateMutationSchema(t *testing.T, db *sql.DB) Principal {
	t.Helper()
	ddl, err := os.ReadFile("testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			mysqlExec(t, db, stmt)
		}
	}
	mysqlExec(t, db, `INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES
		(7,'A','B','owner@example.test','','user',1,1),(8,'C','D','guest@example.test','','user',1,1),
		(9,'E','F','admin@example.test','','admin',1,1)`)
	return Principal{UserID: 7, Role: "user"}
}

func testConnectionDeleteMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	owner := privateMutationSchema(t, db)
	s := Store{DB: db}
	t.Setenv(connectionKeyEnv, "") // Deletion must not decrypt the opaque payload.
	for id := 1; id <= 10; id++ {
		mysqlExec(t, db, `INSERT INTO connections (id,uid,provider,name,meta,enabled,added_at,updated_at)
			VALUES (?,7,'tuya_cloud','Home','{}',?,1,1)`, id, id == 5)
		if id != 4 {
			mysqlExec(t, db, `INSERT INTO connection_credentials VALUES (?,JSON_OBJECT('opaque',?),1)`, id, id)
		}
	}
	// Make an accidental reliance on ON DELETE CASCADE observable.
	mysqlExec(t, db, `CREATE TRIGGER require_cleanup BEFORE DELETE ON connections FOR EACH ROW
		BEGIN IF EXISTS (SELECT 1 FROM connection_credentials WHERE connection_id=OLD.id) THEN
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='credentials still present'; END IF; END`)
	mysqlExec(t, db, `INSERT INTO connection_resources (connection_id,external_id,resource_type,name,capabilities,attributes,available,first_seen_at,last_seen_at)
		VALUES (6,'door','camera','Door','{}','{}',0,1,1)`)
	mysqlExec(t, db, `INSERT INTO switches (owner,enabled,state_updated_at,updated_at,added_at,added_by,connection_id,external_id,is_main)
		VALUES (7,0,1,1,1,'auto',7,'lamp',1)`)
	mysqlExec(t, db, `INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id)
		VALUES ('guest@example.test',7,'accepted','connections',8,1,8)`)
	mysqlExec(t, db, `INSERT INTO user_tile_layout VALUES (8,'home','connection:9',1)`)
	mysqlExec(t, db, `INSERT INTO notification_jobs (kind,device_type,device_id,message,available_at,created_at,updated_at)
		VALUES ('notice','connections',10,'test',1,1,1)`)
	// The fixture permits favorites only for cameras and switches.
	mysqlExec(t, db, `INSERT INTO favorites (user_id,device_type,device_id,position,added_at) VALUES (7,'cams',1,1,1)`)
	for id := int64(5); id <= 10; id++ {
		if err := s.DeleteConnection(ctx, owner, id); err != ErrConnectionDeleteLocked {
			t.Fatalf("delete protected connection %d: %v", id, err)
		}
	}
	if err := s.DeleteConnection(ctx, owner, 1); err != nil {
		t.Fatal(err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM favorites WHERE device_id=1`, "1")
	checkRows := func(ids, credentials string) {
		t.Helper()
		mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM connections`, ids)
		mysqlWant(t, db, `SELECT GROUP_CONCAT(connection_id ORDER BY connection_id) FROM connection_credentials
			WHERE credentials->>'$.opaque'=connection_id`, credentials)
	}
	unchanged := func() { checkRows("2,3,4,5,6,7,8,9,10", "2,3,5,6,7,8,9,10") }
	if got, err := s.DeleteConnections(ctx, owner, []int64{2, 6}, false); err != ErrConnectionDeleteLocked || got != nil {
		t.Fatalf("strict batch: %v, %v", got, err)
	}
	unchanged()

	// Pin the holder and leave exactly one session for the timed-out batch.
	db.SetMaxOpenConns(2)
	holder, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	if _, err := holder.ExecContext(ctx, `SELECT connection_id FROM connection_credentials WHERE connection_id=3 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	mysqlExec(t, db, `SET SESSION innodb_lock_wait_timeout=1`)
	batch := []int64{2, 3}
	got, err := s.DeleteConnections(ctx, owner, batch, true)
	var mysqlErr *mysql.MySQLError
	if got != nil || !errors.As(err, &mysqlErr) || mysqlErr.Number != 1205 {
		t.Fatalf("contended batch: %v, %v", got, err)
	}
	if err := holder.Rollback(); err != nil {
		t.Fatal(err)
	}
	unchanged()

	// Fail after the first deletion and both credential removals.
	mysqlExec(t, db, `CREATE TRIGGER reject_second BEFORE DELETE ON connections FOR EACH ROW
		BEGIN IF OLD.id=3 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject second'; END IF; END`)
	for _, partial := range []bool{false, true} {
		got, err := s.DeleteConnections(ctx, owner, batch, partial)
		if got != nil || !errors.As(err, &mysqlErr) || mysqlErr.Message != "reject second" {
			t.Fatalf("rollback partial=%t: %v, %v", partial, got, err)
		}
		unchanged()
	}
	mysqlExec(t, db, `DROP TRIGGER reject_second`)
	got, err = s.DeleteConnections(ctx, owner, []int64{7, 4, 1}, true)
	if err != nil || !slices.Equal(got, []error{ErrConnectionDeleteLocked, nil, ErrConnectionNotFound}) {
		t.Fatalf("partial batch: %v, %v", got, err)
	}
	checkRows("2,3,5,6,7,8,9,10", "2,3,5,6,7,8,9,10")
	got, err = s.DeleteConnections(ctx, owner, batch, false)
	if err != nil || !slices.Equal(got, []error{nil, nil}) {
		t.Fatalf("strict retry: %v, %v", got, err)
	}
	checkRows("5,6,7,8,9,10", "5,6,7,8,9,10")
}

type tuyaInventoryFixture struct {
	calls  int
	status string
}

func setupTuyaSyncMySQL(t *testing.T, ctx context.Context, db *sql.DB, provider *tuyaInventoryFixture) (Principal, int64, ConnectionSync) {
	t.Helper()
	owner := privateMutationSchema(t, db)
	t.Setenv(connectionKeyEnv, strings.Repeat("ab", 32))
	var meta map[string]any
	if err := json.Unmarshal([]byte(tuyaMeta), &meta); err != nil {
		t.Fatal(err)
	}
	input, err := NewDisabledConnection("tuya_cloud", "Home", meta)
	if err != nil {
		t.Fatal(err)
	}
	s := Store{DB: db}
	created, err := s.CreateDisabledConnection(ctx, owner, input, time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_credentials WHERE JSON_LENGTH(credentials)=1
		AND credentials->>'$.aes256gcm_v1' IS NOT NULL AND credentials NOT LIKE '%fixture-0123456789abcdef-extra%'`, "1")
	mysqlExec(t, db, `INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at,recipient_id)
		VALUES ('guest@example.test',7,'accepted','connections',?,1,8)`, created.ID)
	transport := syncTransport(func(r *http.Request) (*http.Response, error) {
		provider.calls++
		if r.URL.Host != "openapi.tuyaeu.com" || r.Method != "GET" || r.Header.Get("client_id") != "account" || r.Header.Get("sign") == "" {
			t.Fatal("unexpected provider request")
		}
		var body string
		switch r.URL.Path {
		case "/v1.0/token":
			body = `{"access_token":"synthetic"}`
		case "/v1.0/users/user/devices":
			body = `[{"id":"Dev","uid":"user","category":"kg","name":"Lamp"}]`
		case "/v1.0/devices/Dev/specifications":
			body = `{"functions":[{"code":"switch_1","type":"Boolean"},{"code":"switch_2","type":"Boolean"}]}`
		case "/v1.0/devices/Dev/status":
			body = provider.status
		default:
			t.Fatal("unexpected provider path")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"success":true,"result":` + body + `}`))}, nil
	})
	return owner, created.ID, ConnectionSync{Store: s, Transport: transport}
}

func checkTuyaInventory(t *testing.T, db *sql.DB) {
	t.Helper()
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches m JOIN switches c ON c.parent=m.id JOIN connections a ON a.id=m.connection_id
		WHERE m.owner=7 AND c.owner=7 AND c.connection_id=a.id AND m.external_id='Dev' AND c.external_id='Dev'
		AND m.is_main=1 AND m.control_metadata=JSON_OBJECT('device_id','Dev','dp_codes',JSON_ARRAY('switch_1','switch_2'))
		AND c.control_metadata=JSON_OBJECT('device_id','Dev','dp_code',c.external_switch_channel)
		AND a.last_sync_error IS NULL AND a.meta NOT LIKE '%fixture-0123456789abcdef-extra%'`, "2")
}

func testConnectionSyncMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	provider := tuyaInventoryFixture{status: `[{"code":"switch_1","value":true},{"code":"switch_2","value":false}]`}
	owner, id, repo := setupTuyaSyncMySQL(t, ctx, db, &provider)
	check := func(p Principal, at int64, want error) {
		t.Helper()
		row, err := repo.syncConnection(ctx, p, id, func() time.Time { return time.Unix(at, 0) })
		if err != want || err != nil && row.ID != 0 {
			t.Fatalf("sync at %d: got %v, want %v", at, err, want)
		}
		if err == nil && (row.ID != id || row.Status != "online" || row.LastSyncedAt == nil || *row.LastSyncedAt != at || row.Meta["access_secret"] != nil) {
			t.Fatal("invalid sync projection")
		}
	}
	check(owner, 101, ErrConnectionDisabled)
	mysqlExec(t, db, `UPDATE connections SET enabled=1, last_sync_error='old' WHERE id=?`, id)
	check(Principal{UserID: 8, Role: "user"}, 102, ErrConnectionNotFound)
	check(Principal{UserID: 9, Role: "admin"}, 103, ErrConnectionNotFound)
	t.Setenv(connectionKeyEnv, strings.Repeat("cd", 32))
	check(owner, 104, ErrConnectionSync)
	t.Setenv(connectionKeyEnv, strings.Repeat("ab", 32))
	if provider.calls != 0 {
		t.Fatal("provider called before authorization and decryption")
	}
	check(owner, 110, nil)
	checkTuyaInventory(t, db)
	mysqlExec(t, db, `UPDATE switches SET name='Mine',enabled=0,notify=1 WHERE external_switch_channel='switch_1'`)
	check(owner, 120, nil)
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches`, "3")
	const channels = `SELECT GROUP_CONCAT(CONCAT(external_switch_channel,':',state,':',state_updated_at) ORDER BY external_switch_channel) FROM switches`
	const revision = `SELECT CONCAT(sync_revision,':',last_synced_at) FROM connections`
	mysqlWant(t, db, channels, "switch_1:1:110,switch_2:0:110")
	mysqlWant(t, db, revision, "2:120")
	provider.status = `[{"code":"switch_1","value":false},{"code":"switch_2","value":true}]`
	mysqlExec(t, db, `CREATE TRIGGER reject_finish BEFORE UPDATE ON connections FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'`)
	check(owner, 130, ErrConnectionSync)
	mysqlWant(t, db, channels, "switch_1:1:110,switch_2:0:110")
	mysqlWant(t, db, revision, "2:120")
	mysqlExec(t, db, `DROP TRIGGER reject_finish`)
	check(owner, 140, nil)
	mysqlWant(t, db, channels, "switch_1:0:140,switch_2:1:140")
	mysqlWant(t, db, revision, "3:140")
	// The second channel's newer report must fence the entire older discovery,
	// including the first channel update already attempted in this transaction.
	mysqlExec(t, db, `UPDATE switches SET state_updated_at=151 WHERE external_switch_channel='switch_2'`)
	provider.status = `[{"code":"switch_1","value":true},{"code":"switch_2","value":false}]`
	check(owner, 150, ErrConnectionChanged)
	mysqlWant(t, db, channels, "switch_1:0:140,switch_2:1:151")
	mysqlWant(t, db, revision, "3:140")
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches WHERE external_switch_channel='switch_1' AND name='Mine' AND enabled=0 AND notify=1`, "1")
}

func testTuyaSyncEventsMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	provider := tuyaInventoryFixture{status: `[{"code":"switch_1","value":false},{"code":"switch_2","value":false}]`}
	owner, id, repo := setupTuyaSyncMySQL(t, ctx, db, &provider)
	mysqlExec(t, db, `UPDATE connections SET enabled=1 WHERE id=?`, id)
	if _, err := repo.syncConnection(ctx, owner, id, func() time.Time { return time.Unix(110, 0) }); err != nil {
		t.Fatal(err)
	}
	calls := provider.calls
	checkTuyaInventory(t, db)
	// Only opt into notifications; retain the exact inventory written by sync.
	mysqlExec(t, db, `UPDATE switches SET notify=1`)
	check := func(states, jobs string) {
		t.Helper()
		mysqlWant(t, db, `SELECT GROUP_CONCAT(CONCAT(state,':',state_updated_at) ORDER BY is_main DESC, external_switch_channel) FROM switches`, states)
		mysqlWant(t, db, `SELECT COUNT(*) FROM notification_jobs`, jobs)
	}
	source := tuya.EventSource{AccessID: "account", AccessSecret: "fixture-0123456789abcdef-extra", Endpoint: "eu", TuyaUID: "user"}
	apply := func(uid int64, src tuya.EventSource, raw string, want int, wantErr error) {
		t.Helper()
		got, err := repo.Store.ApplyTuyaEvent(ctx, id, uid, src, []byte(raw), time.Unix(200, 0).UTC())
		if got != want || err != wantErr {
			t.Fatalf("changes %d, error %v; want %d, %v", got, err, want, wantErr)
		}
	}
	apply(8, source, tuyaOn, 0, nil) // Accepted invitation is not ownership.
	mysqlExec(t, db, `UPDATE connections SET enabled=0 WHERE id=?`, id)
	apply(owner.UserID, source, tuyaOn, 0, nil)
	mysqlExec(t, db, `UPDATE connections SET enabled=1 WHERE id=?`, id)
	other := source
	other.AccessID = "Account"
	apply(owner.UserID, other, tuyaOn, 0, nil)
	other = source
	other.Endpoint = "us"
	apply(owner.UserID, other, tuyaOn, 0, nil)
	other = source
	other.TuyaUID = "User"
	apply(owner.UserID, other, tuyaOn, 0, nil)
	t.Setenv(connectionKeyEnv, strings.Repeat("cd", 32))
	apply(owner.UserID, source, tuyaOn, 0, ErrTuyaEventDB)
	t.Setenv(connectionKeyEnv, strings.Repeat("ab", 32))
	check("0:110,0:110,0:110", "0")

	apply(owner.UserID, source, tuyaOn, 2, nil)
	apply(owner.UserID, source, tuyaOn, 0, nil)
	check("1:120,1:120,0:110", "2")

	// Rotate outside the event AES key slice: both sources can decode the same
	// fresh report, but only the current full secret may authorize it.
	rotated := source
	rotated.AccessSecret = strings.Replace(source.AccessSecret, "extra", "rotated", 1)
	sealed := syncEnvelope(t, owner.UserID, id, "tuya_cloud", strings.Replace(tuyaMeta, source.AccessSecret, rotated.AccessSecret, 1))
	mysqlExec(t, db, `UPDATE connection_credentials SET credentials=?, updated_at=130 WHERE connection_id=?`, sealed, id)
	apply(owner.UserID, source, tuyaOff, 0, nil)
	check("1:120,1:120,0:110", "2")
	apply(owner.UserID, rotated, tuyaOff, 2, nil)
	apply(owner.UserID, rotated, tuyaOn, 0, nil)
	check("0:140,0:140,0:110", "4")
	mysqlWant(t, db, `SELECT GROUP_CONCAT(COALESCE(s.external_switch_channel,'master') ORDER BY j.id)
 FROM notification_jobs j JOIN switches s ON s.id=j.device_id WHERE j.kind='tuya' AND j.device_type='switches'
 AND j.state='pending' AND j.payload->>'$.filter'='notify_state_change'`, "switch_1,master,switch_1,master")
	checkTuyaInventory(t, db)
	mysqlWant(t, db, `SELECT CONCAT(sync_revision,':',last_synced_at) FROM connections WHERE meta->>'$.access_secret' IS NULL`, "1:110")
	if provider.calls != calls {
		t.Fatal("events contacted inventory provider")
	}
}

func testSwitchCreateMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	owner := privateMutationSchema(t, db)
	s := Store{DB: db}
	now := time.Unix(123, 0)
	cloud, err := NewManualSwitch("Cloud", 1, 0, "tuya_cloud", map[string]any{"endpoint": "eu", "access_id": "fixture", "access_secret": "test", "device_id": "d"})
	if err != nil {
		t.Fatal(err)
	}
	local, err := NewManualSwitch("Local", 1, 1, "tuya_local", map[string]any{"device_id": "l", "ip": "192.0.2.1", "local_key": "k", "version": "3.3"})
	if err != nil {
		t.Fatal(err)
	}
	action := map[string]any{"request": map[string]any{"method": "GET", "url": "http://127.0.0.1/"}}
	custom, err := NewManualSwitch("Custom", 0, 0, "custom", map[string]any{"on": action, "off": action})
	if err != nil {
		t.Fatal(err)
	}
	single, err := s.CreateSwitches(ctx, owner, []ManualSwitch{cloud}, false, now)
	if err != nil || len(single) != 1 || single[0].Err != nil || single[0].Switch.ID <= 0 || single[0].Switch.Owner != owner.UserID {
		t.Fatalf("single: %v", err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches WHERE owner=7 AND name='Cloud' AND control_metadata->>'$.device_id'='d' AND enabled=1 AND notify=0`, "1")
	batch := []ManualSwitch{cloud, local, custom}
	if rows, err := s.CreateSwitches(ctx, owner, batch, false, now); err != ErrSwitchTuyaLocalDenied || rows != nil {
		t.Fatalf("atomic denial: %v", err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches`, "1")
	rows, err := s.CreateSwitches(ctx, owner, batch, true, now)
	if err != nil || len(rows) != 3 || rows[0].Err != nil || rows[0].Switch.ID <= single[0].Switch.ID || rows[1].Err != ErrSwitchTuyaLocalDenied || rows[2].Err != ErrSwitchAddressDenied {
		t.Fatalf("partial create: %v", err)
	}
	mysqlExec(t, db, `UPDATE users SET allow_tuya_local=1, local_connections_allowed=1 WHERE id=7`)
	mysqlExec(t, db, `CREATE TRIGGER reject_local BEFORE INSERT ON switches FOR EACH ROW BEGIN IF NEW.name='Local' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'; END IF; END`)
	if rows, err := s.CreateSwitches(ctx, owner, batch, true, now); err == nil || rows != nil {
		t.Fatal("SQL failure did not abort partial create")
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM switches`, "2")
	mysqlExec(t, db, `DROP TRIGGER reject_local`)
	rows, err = s.CreateSwitches(ctx, owner, batch, false, now)
	if err != nil || len(rows) != 3 {
		t.Fatalf("bulk create: %v", err)
	}
	for i, r := range rows {
		if r.Err != nil || r.Switch.Name != batch[i].name || r.Switch.Owner != owner.UserID || r.Switch.ID <= 0 {
			t.Fatalf("unexpected result at %d", i)
		}
	}
	// Manual creates are not idempotent: replay allocates new rows, never synchronized channels.
	mysqlWant(t, db, `SELECT GROUP_CONCAT(name ORDER BY id) FROM switches WHERE owner=7 AND added_by='user' AND state=0 AND state_updated_at=123 AND added_at=123 AND updated_at=123`, "Cloud,Cloud,Cloud,Local,Custom")
}

func testCameraDeleteBulkMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	owner := privateMutationSchema(t, db)
	s := Store{DB: db}
	mysqlExec(t, db, `INSERT INTO cams (id,owner,enabled,port,username,password,added_at,updated_at) VALUES
		(11,7,0,554,'','',1,1),(12,7,0,554,'','',1,1),(13,8,1,554,'','',1,1),(14,8,0,554,'','',1,1),(15,7,0,554,'','',1,1)`)
	mysqlExec(t, db, `INSERT INTO invitations (email,invited_by,status,device_type,device_id,invited_at) VALUES
		('guest@example.test',7,'accepted','cams',11,1),('guest@example.test',7,'accepted','cams',12,1),('OWNER@example.test',8,'accepted','cams',13,1)`)
	mysqlExec(t, db, `INSERT INTO sharings (uid,type,updated_at,added_at,device_type,device_id) VALUES (7,'stream',1,1,'cams',11),(7,'stream',1,1,'cams',12)`)
	mysqlExec(t, db, `INSERT INTO favorites (user_id,device_type,device_id,position,added_at) VALUES (8,'cams',11,1,1),(7,'cams',12,1,1),(7,'switches',11,1,1)`)
	mysqlExec(t, db, `INSERT INTO user_tile_layout VALUES (8,'cams','cam:11',1),(7,'cams','cam:12',1),(7,'home','cam:11',1)`)
	mysqlExec(t, db, `INSERT INTO motion_events (cam_id,detected_at,object_type,confidence,object_size,photo_filename) VALUES (15,1,'cat',1,1,'fixture.jpg')`)
	ids := []int64{12, 14, 13, 15, 11}
	if rows, err := s.DeleteCameras(ctx, owner, ids, false); err != ErrCameraNotFound || rows != nil {
		t.Fatalf("atomic request order: %v", err)
	}
	mysqlExec(t, db, `CREATE TRIGGER reject_second BEFORE DELETE ON cams FOR EACH ROW BEGIN IF OLD.id=12 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rollback'; END IF; END`)
	if rows, err := s.DeleteCameras(ctx, owner, ids, true); err == nil || rows != nil {
		t.Fatal("SQL failure did not abort partial delete")
	}
	const cascade = `SELECT CONCAT_WS(':',(SELECT COUNT(*) FROM cams),(SELECT COUNT(*) FROM invitations WHERE device_id IN (11,12)),
		(SELECT COUNT(*) FROM sharings),(SELECT COUNT(*) FROM favorites WHERE device_type='cams'),(SELECT COUNT(*) FROM user_tile_layout WHERE area='cams'))`
	mysqlWant(t, db, cascade, "5:2:2:2:2")
	mysqlExec(t, db, `DROP TRIGGER reject_second`)
	for _, want := range []error{nil, ErrCameraNotFound} {
		rows, err := s.DeleteCameras(ctx, owner, ids, true)
		if err != nil || len(rows) != len(ids) || rows[11] != want || rows[12] != want || rows[13] != ErrCameraNotManageable || rows[14] != ErrCameraNotFound || rows[15] != ErrCameraDeleteLocked {
			t.Fatalf("partial delete: %v, %v", rows, err)
		}
		mysqlWant(t, db, cascade, "3:0:0:0:0")
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM motion_events WHERE cam_id=15`, "1")
	mysqlWant(t, db, `SELECT COUNT(*) FROM favorites WHERE device_type='switches' AND device_id=11`, "1")
	mysqlWant(t, db, `SELECT COUNT(*) FROM user_tile_layout WHERE area='home' AND tile_key='cam:11'`, "1")
	mysqlExec(t, db, `INSERT INTO cams (id,owner,port,username,password,added_at,updated_at) VALUES (16,7,554,'','',1,1)`)
	rows, err := s.DeleteCameras(ctx, Principal{UserID: 9, Role: "admin"}, []int64{16, 14}, false)
	if err != nil || len(rows) != 2 || rows[14] != nil || rows[16] != nil {
		t.Fatalf("admin cross-owner atomic delete: %v, %v", rows, err)
	}
	mysqlWant(t, db, `SELECT GROUP_CONCAT(id ORDER BY id) FROM cams`, "13,15")
}

func testUserGrantEmailMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	owner := privateMutationSchema(t, db)
	s, now := Store{DB: db}, time.Unix(42, 0)
	admin := Principal{UserID: 9, Role: "admin"}
	guest := Principal{UserID: 8, Role: "user"}
	mysqlExec(t, db, `INSERT INTO cams (id,owner,port,username,password,updated_at,added_at) VALUES (1,7,80,'','',1,1)`)
	mysqlExec(t, db, `INSERT INTO invitations (id,email,invited_by,status,device_type,device_id,invited_at,recipient_id) VALUES
	 (1,'Orphan@example.test',7,'accepted','switches',1,1,NULL),
	 (2,'Guest@example.test',7,'accepted','cams',1,1,NULL),
	 (3,'bound@example.test',7,'accepted','cams',1,1,8),
	 (4,'owner@example.test',8,'accepted','connections',2,1,7),
	 (5,'pending@example.test',8,'pending','switches',3,1,NULL),
	 (6,'absent@example.test',7,'pending','cams',1,1,NULL),
	 (7,'admin@example.test',7,'pending','cams',1,1,NULL),
	 (8,'pending@example.test',8,'pending','cams',1,1,NULL),
	 (9,'orphan@example.test',7,'pending','cams',1,1,9)`)
	// The guard must still catch case variants on a binary legacy column.
	mysqlExec(t, db, `ALTER TABLE invitations MODIFY email VARCHAR(255) COLLATE utf8mb4_bin NOT NULL`)
	patch := func(p Principal, email string, want error) {
		t.Helper()
		rows, err := s.PatchUserProfiles(ctx, p, []UserPatch{{ID: p.UserID, Email: &email}}, false, now)
		if err != nil || len(rows) != 1 || rows[0].Err != want {
			t.Fatalf("patch %s: %+v, %v; want %v", email, rows, err, want)
		}
	}
	patch(guest, "other@example.test", ErrEmailTaken)
	patch(guest, "GUEST@example.test", nil)
	patch(owner, "orphan@example.test", ErrEmailTaken)
	patch(owner, "bound@example.test", ErrEmailTaken)
	patch(owner, "pending@example.test", nil)
	mysqlWant(t, db, `SELECT recipient_id FROM invitations WHERE id=4`, "7")
	mysqlWant(t, db, `SELECT COUNT(*) FROM invitations WHERE id IN (1,2) AND recipient_id IS NULL AND status='accepted'`, "2")
	mysqlWant(t, db, `SELECT email FROM users WHERE id=8`, "GUEST@example.test")
	if uid, token, err := s.Register(ctx, "A", "B", "orphan@example.test", "password", "ua", "127.0.0.1", now); err != ErrEmailTaken || uid != 0 || token != "" {
		t.Fatalf("registration: uid %d, err %v", uid, err)
	}
	fresh := NewUser{Name: "A", Surname: "B", Email: "owner@example.test", Password: "password"}
	blocked := fresh
	blocked.Email = "Orphan@example.test"
	for _, batch := range [][]NewUser{{blocked}, {fresh, blocked}} {
		if rows, err := s.CreateUsers(ctx, admin, batch, false, now); rows != nil || !errors.Is(err, ErrEmailTaken) {
			t.Fatalf("atomic create: %+v, %v", rows, err)
		}
		mysqlWant(t, db, `SELECT COUNT(*) FROM users`, "3")
	}
	rows, err := s.CreateUsers(ctx, admin, []NewUser{blocked, fresh}, true, now)
	if err != nil || len(rows) != 2 || rows[0].Err == nil || rows[0].Err.Email != "orphan@example.test" || rows[1].User.ID == 0 {
		t.Fatalf("partial create: %+v, %v", rows, err)
	}
	for _, id := range []int64{6, 9} {
		if _, _, err := s.AcceptInvitation(ctx, admin, id, now); err != ErrInvitationWriteRecipientAbsent {
			t.Fatalf("accept for absent or mismatched recipient %d: %v", id, err)
		}
	}
	if _, changed, err := s.AcceptInvitation(ctx, owner, 8, now); err != nil || !changed {
		t.Fatalf("accept for current recipient: %v, %v", changed, err)
	}
	mysqlWant(t, db, `SELECT recipient_id FROM invitations WHERE id=8`, "7")
	patch(owner, "other@example.test", ErrEmailTaken)
	// Race a direct acceptance with a rename. If acceptance commits, the
	// recipient must retain that address. A lock victim may safely retry.
	start := make(chan struct{})
	accepted := make(chan error, 1)
	go func() {
		<-start
		_, _, err := s.AcceptInvitation(ctx, admin, 7, now)
		accepted <- err
	}()
	newEmail := "renamed@example.test"
	close(start)
	patched, patchErr := s.PatchUserProfiles(ctx, admin, []UserPatch{{ID: 9, Email: &newEmail}}, false, now)
	acceptErr := <-accepted
	deadlock := func(err error) bool { var e *mysql.MySQLError; return errors.As(err, &e) && e.Number == 1213 }
	if acceptErr != nil && acceptErr != ErrInvitationWriteRecipientAbsent && !deadlock(acceptErr) {
		t.Fatal(acceptErr)
	}
	if patchErr != nil && !deadlock(patchErr) {
		t.Fatal(patchErr)
	}
	if acceptErr == nil {
		mysqlWant(t, db, `SELECT COUNT(*) FROM invitations i JOIN users u ON i.recipient_id=u.id AND i.email=u.email WHERE i.id=7 AND u.id=9 AND i.status='accepted'`, "1")
		if patchErr == nil && patched[0].Err != ErrEmailTaken {
			t.Fatalf("rename after acceptance: %+v", patched)
		}
	} else {
		mysqlWant(t, db, `SELECT status FROM invitations WHERE id=7`, "pending")
		mysqlWant(t, db, `SELECT email FROM users WHERE id=9`, newEmail)
	}
}
