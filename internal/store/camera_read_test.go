package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestCameraDiscoveryGuards(t *testing.T) {
	if err := (Store{}).CheckCameraDiscovery(context.Background(), Principal{Role: "admin"}, 1); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous administrator: %v", err)
	}
	if err := (Store{}).CheckCameraDiscovery(context.Background(), Principal{UserID: 1}, 1); !errors.Is(err, ErrNoDB) {
		t.Fatalf("missing database: %v", err)
	}
}

func TestCameraQueryValidation(t *testing.T) {
	p := Principal{UserID: 2, Role: "user"}
	for _, tc := range []struct {
		q    RuntimeQuery
		want error
	}{
		{RuntimeQuery{}, ErrInvalidPage},
		{RuntimeQuery{Limit: 25, Sort: []filtering.SortTerm{{Field: "password"}}}, ErrInvalidSort},
		{RuntimeQuery{Limit: 25, Search: []listquery.SearchTerm{{Field: "control_password", Method: "include", Value: "x"}}}, ErrInvalidSearch},
		{RuntimeQuery{Limit: 25, Search: []listquery.SearchTerm{{Field: "enabled", Method: "equals", Value: "x"}}}, ErrInvalidSearch},
	} {
		if _, _, err := (Store{}).ListCameraMetadata(context.Background(), p, tc.q); !errors.Is(err, tc.want) {
			t.Errorf("query %+v: got %v, want %v", tc.q, err, tc.want)
		}
	}
	if _, err := (Store{}).ReadCameraMetadata(context.Background(), Principal{Role: "admin"}, 1); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous administrator: %v", err)
	}
}

// Uses connection-local temporary tables only, as in the other MySQL query tests.
func TestCameraReadMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against MySQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testCameraReadMySQL(t, ctx, db)
}

func testCameraReadMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY, email VARCHAR(255) COLLATE utf8mb4_bin)`,
		`CREATE TEMPORARY TABLE invitations (device_type VARCHAR(16), device_id INT, status VARCHAR(16), email VARCHAR(255) COLLATE utf8mb4_bin, recipient_id INT)`,
		`CREATE TEMPORARY TABLE connections (id INT PRIMARY KEY, uid INT, enabled SMALLINT)`,
		`CREATE TEMPORARY TABLE connection_resources (id INT PRIMARY KEY, connection_id INT, resource_type VARCHAR(16), available SMALLINT)`,
		`CREATE TEMPORARY TABLE cams (id INT PRIMARY KEY, owner INT, name VARCHAR(255), enabled SMALLINT,
			protocol VARCHAR(255), address VARCHAR(255), port INT DEFAULT 554, path VARCHAR(255) DEFAULT '/test',
			control_protocol VARCHAR(255), onvif_enabled SMALLINT DEFAULT 0, onvif_snapshot_enabled SMALLINT DEFAULT 0,
			onvif_ptz_enabled SMALLINT DEFAULT 0, record SMALLINT, record_type VARCHAR(255), last_used BIGINT,
			last_used_by INT, last_watched BIGINT, last_watched_by INT, updated_at BIGINT DEFAULT 20, added_at BIGINT DEFAULT 10,
			notify SMALLINT DEFAULT 0, username VARCHAR(255) DEFAULT 'stream-user', password VARCHAR(255) DEFAULT 'stream-secret',
			control_address VARCHAR(255), control_port INT, control_username VARCHAR(255), control_password VARCHAR(255),
			record_metadata JSON, connection_resource_id INT)`,
		`INSERT INTO users VALUES (1,'owner@example.test'),(2,'Guest@EXAMPLE.TEST'),(3,'stranger@example.test'),(5,'reused@example.test')`,
		`INSERT INTO connections VALUES (1,1,1),(2,1,0),(3,3,1)`,
		`INSERT INTO connection_resources VALUES (1,1,'camera',1),(2,2,'camera',1),(3,1,'camera',0),
			(4,1,'switch',1),(5,3,'camera',1),(6,1,'camera',1),(7,1,'camera',1),(8,1,'camera',1)`,
		`INSERT INTO cams (id,owner,name,enabled,connection_resource_id) VALUES
			(1,1,'direct%_',1,NULL),(2,1,'pending',1,NULL),(3,1,'disabled direct',0,NULL),
			(4,1,'connection',1,1),(5,1,'disabled connection',1,2),(6,1,'unavailable resource',1,3),
			(7,1,'wrong resource type',1,4),(8,1,'wrong connection owner',1,5),
			(9,1,'disabled imported camera',0,6),(10,2,'own disabled camera',0,NULL),(11,1,'missing resource',1,200),
			(12,1,'direct wrong email',1,NULL),(13,1,'wrong invitation type',1,NULL),
			(14,1,'direct but unavailable',1,3),(15,1,'connection only',1,7),(16,1,'not invited',1,NULL)`,
		`UPDATE cams SET control_password = 'control-secret', record_metadata = '{"local":{"path":"/secret/recordings"}}',
			address = 'user:secret@example.test', path = '/test?token=source-secret' WHERE id = 1`,
		`UPDATE cams SET address = 'own.example.test' WHERE id = 10`,
		`INSERT INTO invitations VALUES ('cams',1,'accepted','guest@example.test',NULL),
			('cams',2,'pending','guest@example.test',2),('cams',3,'accepted','guest@example.test',2),
			('cams',16,'accepted','guest@example.test',3),('cams',12,'accepted','other@example.test',2),('switches',13,'accepted','guest@example.test',2),
			('cams',14,'accepted','guest@example.test',2),('connections',1,'accepted','other@example.test',2),
			('connections',1,'accepted','stranger@example.test',NULL),
			('connections',1,'accepted','reused@example.test',1),('connections',2,'accepted','guest@example.test',2),
			('connections',3,'accepted','guest@example.test',2)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	s := Store{DB: db}
	for _, tc := range []struct {
		name string
		p    Principal
		ids  []int64
	}{
		{"owner", Principal{UserID: 1}, []int64{1, 2, 3, 4, 7, 8, 9, 12, 13, 15, 16}},
		{"admin", Principal{UserID: 3, Role: "admin"}, []int64{1, 2, 3, 4, 7, 8, 9, 10, 12, 13, 15, 16}},
		{"guest", Principal{UserID: 2}, []int64{1, 4, 10, 15}},
		{"uninvited", Principal{UserID: 3}, nil},
		{"connection email with wrong recipient", Principal{UserID: 5}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, total, err := s.ListCameraMetadata(ctx, tc.p, RuntimeQuery{Limit: 25})
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64
			for _, cam := range rows {
				ids = append(ids, cam.ID)
			}
			if total != len(tc.ids) || !reflect.DeepEqual(ids, tc.ids) {
				t.Fatalf("list = %v (total %d), want %v", ids, total, tc.ids)
			}
			found := make(map[int64]CameraMetadata)
			for _, cam := range rows {
				found[cam.ID] = cam
			}
			for id := int64(1); id <= 17; id++ {
				got, err := s.ReadCameraMetadata(ctx, tc.p, id)
				want, visible := found[id]
				if check := s.CheckCameraDiscovery(ctx, tc.p, id); visible && check != nil || !visible && !errors.Is(check, ErrCameraNotFound) {
					t.Errorf("camera %d visible=%t, discovery returned %v", id, visible, check)
				}
				if !visible {
					if !errors.Is(err, ErrCameraNotFound) {
						t.Errorf("read invisible/missing %d: %v", id, err)
					}
					continue
				}
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("read %d disagrees with list: %v", id, err)
				}
				full := tc.p.Role == "admin" || got.Owner == tc.p.UserID
				if full != (got.CameraOwnerMetadata != nil) || full && got.Password != "stream-secret" {
					t.Errorf("unexpected projection for camera %d (full view expected: %t)", id, full)
				}
				if !full && (got.Address != nil || got.Path != "") {
					t.Errorf("source endpoint exposed for camera %d", id)
				}
				if full && id == 1 && (got.Address == nil || *got.Address != "user:secret@example.test" || got.Path != "/test?token=source-secret") {
					t.Error("owner view is missing source fields")
				}
			}
		})
	}
	guest := Principal{UserID: 2}
	batch, err := s.ReadCameraMetadataBulk(ctx, guest, []int64{10, 4, 1})
	if err != nil || len(batch) != 3 || batch[0].ID != 10 || batch[1].ID != 4 || batch[2].ID != 1 || batch[1].Address != nil || batch[1].Path != "" {
		t.Fatalf("bulk visibility, order or redaction incorrect: len=%d, err=%v", len(batch), err)
	}
	for _, id := range []int64{3, 16, 17} {
		batch, err := s.ReadCameraMetadataBulk(ctx, guest, []int64{1, id})
		if !errors.Is(err, ErrCameraNotFound) || batch != nil {
			t.Fatalf("partial batch disclosed: len=%d, err=%v", len(batch), err)
		}
	}
	q := RuntimeQuery{Limit: 1, Search: []listquery.SearchTerm{{Field: "name", Method: "include", Value: "%_"}}}
	rows, total, err := s.ListCameraMetadata(ctx, guest, q)
	if err != nil || total != 1 || len(rows) != 1 || rows[0].ID != 1 {
		t.Fatalf("literal query: total = %d, len = %d, err = %v", total, len(rows), err)
	}
	q.Search = []listquery.SearchTerm{{Field: "address", Method: "ends", Value: "example.test"}}
	q.Sort = []filtering.SortTerm{{Field: "address", Desc: true}}
	for _, tc := range []struct {
		p    Principal
		id   int64
		size int
	}{
		{guest, 10, 1},
		{Principal{UserID: 1}, 1, 1},
		{Principal{UserID: 3, Role: "admin"}, 1, 2},
	} {
		rows, total, err := s.ListCameraMetadata(ctx, tc.p, q)
		if err != nil || total != tc.size || len(rows) != 1 || rows[0].ID != tc.id {
			t.Fatalf("address search for user %d: total = %d, len = %d, err = %v", tc.p.UserID, total, len(rows), err)
		}
	}
	q.Search, q.Limit = nil, 25
	rows, _, err = s.ListCameraMetadata(ctx, guest, q)
	if err != nil || len(rows) != 4 || rows[0].ID != 10 {
		t.Fatalf("address sort did not mask shared rows: len = %d, err = %v", len(rows), err)
	}

	// Exercise actual media SQL on otherwise eligible local cameras.
	guest.SessionID = 1
	mysqlExec(t, db, "CREATE TEMPORARY TABLE global_settings (`key` VARCHAR(64), value JSON)")
	mysqlExec(t, db, `INSERT INTO invitations VALUES ('cams',13,'accepted','guest@example.test',2)`)
	mysqlExec(t, db, `UPDATE cams SET protocol='rtsp', address='fixture', record=1, record_type='local',
		record_metadata='{"local":{"path":"/fixture"}}' WHERE id IN (1,13,16)`)
	if rows, err := s.ReadCameraMetadataBulk(ctx, guest, []int64{13, 1}); err != nil || len(rows) != 2 || rows[0].ID != 13 || rows[1].ID != 1 || rows[0].CameraOwnerMetadata != nil {
		t.Fatalf("matching bound and legacy metadata: %v, %v", rows, err)
	}
	for _, tc := range []struct {
		id   int64
		want error
	}{
		{1, nil},                // legacy NULL recipient
		{13, nil},               // matching recipient
		{16, ErrCameraNotFound}, // same email, different recipient
	} {
		if _, err := s.ReadCameraStreamSource(ctx, guest, tc.id); err != tc.want {
			t.Errorf("stream %d: %v, want %v", tc.id, err, tc.want)
		}
		if err := s.CheckCameraSnapshot(ctx, guest, 0, tc.id); err != tc.want {
			t.Errorf("snapshot %d: %v, want %v", tc.id, err, tc.want)
		}
		if _, err := s.ReadCameraRecordingDirectory(ctx, guest, tc.id); err != tc.want {
			t.Errorf("recordings %d: %v, want %v", tc.id, err, tc.want)
		}
	}
	if _, err := s.ReadCameraRecordingDirectory(ctx, guest, 15); err != ErrCameraNotFound {
		t.Fatalf("recordings with connection grant: %v", err)
	}
}
