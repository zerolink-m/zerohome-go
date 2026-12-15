package store

import (
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/providers/ufanet"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

func ufanetCatalog(t *testing.T, cameras, skuds string) *ufanet.AccountClient {
	t.Helper()
	transport, err := ufanet.NewFixtureTransport(map[string]ufanet.FixtureResponse{
		ufanet.CameraFixtureOrigin + "/cameras?page=1": {Body: cameras},
		ufanet.SmartHomeFixtureOrigin + "/skuds":       {Body: skuds},
	})
	if err != nil {
		t.Fatal(err)
	}
	client, err := ufanet.NewAccountClient(transport)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestUfanetInventoryMySQL(t *testing.T) {
	server := testmysql.Start(t)
	mysqlExec(t, server.Admin, `CREATE DATABASE ufanet CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci`)
	db := server.Open(t, "ufanet")
	owner := privateMutationSchema(t, db)
	s := Store{DB: db}
	ctx := t.Context()
	t.Setenv(connectionKeyEnv, "")
	mysqlExec(t, db, `INSERT INTO connections (id,uid,provider,name,meta,enabled,added_at,updated_at,last_sync_error) VALUES
		(1,7,'ufanet-smart-home','Home','{}',1,1,1,'old'),
		(2,7,'UFANET-smart-home','Other','{}',1,1,1,NULL),
		(3,7,'ufanet-smart-home','Disabled','{}',0,1,1,NULL),
		(4,8,'ufanet-smart-home','Guest','{}',1,1,1,NULL)`)
	mysqlExec(t, db, `INSERT INTO connection_credentials VALUES (1,'{"opaque":"private"}',1)`)
	const cameras = `{"current":1,"pages":1,"count":1,"results":[{"number":"Cam","title":"Lobby","address":"Street","permission":"view","token_l":"private"}]}`
	const skuds = `{"authenticated":true,"results":[{"id":"Cam","address":"Gate","shared":true,"has_camera":false,"password":"private"}]}`
	const empty = `{"authenticated":true,"results":[]}`
	client := ufanetCatalog(t, cameras, skuds)
	for _, tc := range []struct {
		p    Principal
		id   int64
		want error
	}{
		{Principal{UserID: 9, Role: "admin"}, 1, ErrConnectionNotFound},
		{Principal{UserID: 7, Role: "guest"}, 1, ErrForbidden},
		{owner, 2, ErrConnectionNotFound}, {owner, 3, ErrConnectionDisabled}, {owner, 4, ErrConnectionNotFound},
	} {
		if err := s.SyncUfanetInventory(ctx, tc.p, tc.id, client); err != tc.want {
			t.Fatalf("scope %d: %v", tc.id, err)
		}
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_resources`, "0")
	for range 2 {
		if err := s.SyncUfanetInventory(ctx, owner, 1, client); err != nil {
			t.Fatal(err)
		}
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_resources`, "2")
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_resources WHERE connection_id=1 AND external_id='Cam' AND available=1 AND
		((resource_type='camera' AND name='Lobby' AND capabilities=JSON_OBJECT() AND attributes=JSON_OBJECT('address','Street','permission','view')) OR
		(resource_type='skud' AND name='Gate' AND capabilities=CAST('{"open":true}' AS JSON) AND attributes=CAST('{"address":"Gate","has_camera":false}' AS JSON)))`, "2")
	mysqlWant(t, db, `SELECT COUNT(*) FROM connections WHERE id=1 AND status='online' AND sync_revision=2 AND last_sync_error IS NULL
		AND last_checked_at=last_synced_at AND last_synced_at=updated_at`, "1")
	mysqlExec(t, db, `UPDATE connection_resources SET available=0,first_seen_at=1,last_seen_at=2 WHERE resource_type='camera'`)
	var original int64
	if err := db.QueryRowContext(ctx, `SELECT id FROM connection_resources WHERE resource_type='camera'`).Scan(&original); err != nil {
		t.Fatal(err)
	}
	renamed := strings.Replace(cameras, "Lobby", "Hall", 1)
	for _, bad := range []*ufanet.AccountClient{
		ufanetCatalog(t, renamed, `{"authenticated":false,"results":[]}`),
		ufanetCatalog(t, strings.Replace(renamed, "Cam", "cam", 1), empty),
		ufanetCatalog(t, strings.Replace(renamed, "Cam", strings.Repeat("a", 256), 1), empty),
	} {
		if err := s.SyncUfanetInventory(ctx, owner, 1, bad); err != ErrConnectionSync {
			t.Fatalf("invalid catalog: %v", err)
		}
	}
	if err := s.applyUfanetInventory(ctx, owner.UserID, 1, 1, []ufanet.Resource{}, []ufanet.Resource{}); err != ErrConnectionChanged {
		t.Fatalf("stale revision: %v", err)
	}
	mysqlExec(t, db, `CREATE TRIGGER reject_skud BEFORE UPDATE ON connection_resources FOR EACH ROW BEGIN
		IF OLD.resource_type='skud' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='private'; END IF; END`)
	if err := s.SyncUfanetInventory(ctx, owner, 1, ufanetCatalog(t, renamed, skuds)); err != ErrConnectionSync {
		t.Fatalf("second write: %v", err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_resources WHERE name='Lobby' AND available=0 AND last_seen_at=2`, "1")
	mysqlWant(t, db, `SELECT sync_revision FROM connections WHERE id=1`, "2")
	mysqlExec(t, db, `DROP TRIGGER reject_skud`)
	if err := s.SyncUfanetInventory(ctx, owner, 1, ufanetCatalog(t, renamed, empty)); err != nil {
		t.Fatal(err)
	}
	var current int64
	if err := db.QueryRowContext(ctx, `SELECT id FROM connection_resources WHERE name='Hall' AND available=1 AND first_seen_at=1 AND last_seen_at>2`).Scan(&current); err != nil || current != original {
		t.Fatalf("resource identity: %d, %v", current, err)
	}
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_resources WHERE name='Gate' AND available=1`, "1")
	mysqlWant(t, db, `SELECT COUNT(*) FROM connection_credentials WHERE connection_id=1 AND credentials=JSON_OBJECT('opaque','private') AND updated_at=1`, "1")
}
