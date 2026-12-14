package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestMotionQuerySQL(t *testing.T) {
	q := RuntimeQuery{Search: []listquery.SearchTerm{
		{Field: "detected_at", Method: "exactly", Value: " 1_000 "},
		{Field: "license_plate", Method: "include", Value: "%_="},
		{Field: "id", Method: "equals", Value: "9223372036854775808"},
	}}
	where, order, args, err := motionQuerySQL(q)
	if err != nil || where != " AND event.detected_at = ? AND CAST(event.license_plate AS CHAR) LIKE ? ESCAPE '=' AND 1=0" ||
		order != " ORDER BY event.detected_at DESC, event.id ASC" || !reflect.DeepEqual(args, []any{int64(1000), "%=%=_==%"}) {
		t.Fatalf("where=%q order=%q args=%#v err=%v", where, order, args, err)
	}
	q.Search = []listquery.SearchTerm{{Field: "photo_key", Method: "include", Value: "test"}}
	if _, _, _, err := motionQuerySQL(q); !errors.Is(err, ErrInvalidSearch) {
		t.Fatalf("key search: %v", err)
	}
	q.Search = nil
	q.Sort = []filtering.SortTerm{{Field: "photo_filename"}}
	if _, _, _, err := motionQuerySQL(q); !errors.Is(err, ErrInvalidSort) {
		t.Fatalf("filename sort: %v", err)
	}
}

// All fixture tables are temporary and connection-local. Use a disposable DSN.
func TestMotionReadMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to an isolated scratch database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	testMotionReadMySQL(t, ctx, db)
}

func testMotionReadMySQL(t *testing.T, ctx context.Context, db *sql.DB) {
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY, email VARCHAR(255) COLLATE utf8mb4_bin)`,
		`CREATE TEMPORARY TABLE invitations (device_type VARCHAR(16), device_id INT, status VARCHAR(16), email VARCHAR(255) COLLATE utf8mb4_bin, recipient_id INT)`,
		`CREATE TEMPORARY TABLE connections (id INT PRIMARY KEY, uid INT, enabled SMALLINT)`,
		`CREATE TEMPORARY TABLE connection_resources (id INT PRIMARY KEY, connection_id INT, resource_type VARCHAR(16), available SMALLINT)`,
		`CREATE TEMPORARY TABLE cams (id INT PRIMARY KEY, owner INT NOT NULL, enabled SMALLINT NOT NULL, connection_resource_id INT)`,
		`CREATE TEMPORARY TABLE motion_events (id BIGINT PRIMARY KEY, cam_id INT, detected_at BIGINT,
			object_type ENUM('person','dog','cat','car'), confidence FLOAT, object_size FLOAT, license_plate VARCHAR(20),
			photo_filename VARCHAR(255), photo_key VARCHAR(255), photo_state VARCHAR(16), bbox_x INT, bbox_y INT,
			bbox_width INT, bbox_height INT, notified_user_ids TEXT)`,
		`INSERT INTO users VALUES (1,'owner@example.test'),(2,'Guest@EXAMPLE.TEST'),(3,'stranger@example.test'),(5,'reused@example.test'),(4,'İ@EXAMPLE.TEST')`,
		`INSERT INTO connections VALUES (1,1,1),(2,1,0),(3,3,1)`,
		`INSERT INTO connection_resources VALUES (1,1,'camera',1),(2,1,'camera',1),(3,2,'camera',1),
			(4,1,'camera',0),(5,1,'switch',1),(6,3,'camera',1),(7,1,'camera',0)`,
		`INSERT INTO cams VALUES (1,1,0,NULL),(2,1,1,NULL),(3,1,1,1),(4,1,0,2),(5,1,1,3),(6,1,1,4),
			(7,1,1,5),(8,1,1,6),(9,1,1,NULL),(10,1,0,7),(11,1,1,NULL),(13,1,1,NULL),(14,1,1,NULL),(15,1,0,NULL),(16,1,0,NULL)`,
		`INSERT INTO invitations VALUES ('cams',1,'accepted','guest@example.test',NULL),('cams',13,'accepted','guest@example.test',3),('cams',2,'pending','guest@example.test',2),
			('connections',1,'accepted','unrelated@example.test',2),('connections',1,'accepted','stranger@example.test',NULL),
			('connections',1,'accepted','reused@example.test',1),
			('connections',2,'accepted','guest@example.test',2),('connections',3,'accepted','guest@example.test',2),
			('cams',9,'accepted','other@example.test',2),('cams',10,'accepted','guest@example.test',2),
			('switches',11,'accepted','guest@example.test',2),('cams',15,'accepted','i@example.test',4),
			('cams',16,'accepted','i̇@example.test',NULL)`,
		`INSERT INTO motion_events (id,cam_id,detected_at,object_type,confidence,object_size,photo_filename,photo_key,photo_state)
			SELECT id,id,10,'person',0.5,0.25,'10_person.jpg','s3/private/fixture','private-state' FROM cams WHERE id != 14`,
		`INSERT INTO motion_events (id,cam_id,detected_at,object_type,confidence,object_size,license_plate,photo_filename,bbox_x,notified_user_ids) VALUES
			(20,1,30,'car',0.75,0.5,'ABC%_','30_car.jpg',2,'[2]'),(21,1,20,'car',0.5,0.25,'ABC12','20_car.jpg',NULL,NULL),
			(22,12,100,'dog',0.5,0.25,NULL,'orphan.jpg',NULL,NULL)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	s := Store{DB: db}
	guest, owner, admin, stranger := Principal{UserID: 2}, Principal{UserID: 1}, Principal{UserID: 3, Role: "admin"}, Principal{UserID: 3}
	for _, tc := range []struct {
		name string
		p    Principal
		id   int64
		want error
	}{
		{"disabled legacy direct by current email", guest, 1, nil},
		{"pending direct", guest, 2, ErrForbidden},
		{"connection accepted by recipient id", guest, 3, nil},
		{"connection email alone", stranger, 3, ErrForbidden},
		{"connection email with wrong recipient", Principal{UserID: 5}, 3, ErrForbidden},
		{"disabled camera connection only", guest, 4, ErrForbidden},
		{"disabled connection", guest, 5, ErrForbidden},
		{"unavailable resource", guest, 6, ErrForbidden},
		{"wrong resource type", guest, 7, ErrForbidden},
		{"wrong connection owner", guest, 8, ErrForbidden},
		{"direct recipient id alone", guest, 9, ErrForbidden},
		{"direct invite to disabled unavailable camera", guest, 10, nil},
		{"wrong invitation type", guest, 11, ErrForbidden},
		{"missing camera", guest, 12, ErrCameraNotFound},
		{"owner of unavailable camera", owner, 6, nil},
		{"admin reads disabled camera", admin, 4, nil},
		{"direct email with wrong recipient", guest, 13, ErrForbidden},
		{"stranger", stranger, 13, ErrForbidden},
		{"Unicode distinct lowercased email", Principal{UserID: 4}, 15, ErrForbidden},
		{"Unicode matching lowercased email", Principal{UserID: 4}, 16, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, total, err := s.ListMotionEvents(ctx, tc.p, tc.id, RuntimeQuery{Limit: 50})
			if !errors.Is(err, tc.want) || (tc.want != nil && (rows != nil || total != 0)) {
				t.Fatalf("list: %v (rows=%d total=%d), want %v", err, len(rows), total, tc.want)
			}
			readID := tc.id
			if readID == 12 {
				readID = 22 // an existing event whose camera no longer exists
			}
			if err := s.CheckMotionDiscovery(ctx, tc.p, tc.id, false); !errors.Is(err, tc.want) {
				t.Fatalf("list discovery: %v, want %v", err, tc.want)
			}
			if err := s.CheckMotionDiscovery(ctx, tc.p, readID, true); !errors.Is(err, tc.want) {
				t.Fatalf("detail discovery: %v, want %v", err, tc.want)
			}
			e, err := s.ReadMotionEvent(ctx, tc.p, readID)
			if !errors.Is(err, tc.want) || (tc.want != nil && e != (MotionEventMetadata{})) {
				t.Fatalf("detail: %v, want %v", err, tc.want)
			}
			if tc.want == nil && (len(rows) != total || total == 0 || e.CameraID != tc.id || e.ID != readID) {
				t.Fatalf("authorized read/list malformed: event=%+v total=%d", e, total)
			}
			ref, err := s.ReadMotionPhotoReference(ctx, tc.p, readID)
			if !errors.Is(err, tc.want) || (tc.want != nil && ref != (MotionPhotoReference{})) {
				t.Fatalf("photo reference: %+v, %v; want %v", ref, err, tc.want)
			}
			if tc.want == nil && ref != (MotionPhotoReference{CameraID: tc.id, Filename: "10_person.jpg", Key: "s3/private/fixture"}) {
				t.Fatalf("unexpected authorized photo reference: %+v", ref)
			}
		})
	}
	if _, err := s.ReadMotionEvent(ctx, admin, 200); !errors.Is(err, ErrMotionEventNotFound) {
		t.Fatalf("missing event: %v", err)
	}
	if ref, err := s.ReadMotionPhotoReference(ctx, guest, 200); !errors.Is(err, ErrMotionEventNotFound) || ref != (MotionPhotoReference{}) {
		t.Fatalf("missing photo event: %+v, %v", ref, err)
	}
	if ref, err := s.ReadMotionPhotoReference(ctx, guest, 20); err != nil || ref != (MotionPhotoReference{CameraID: 1, Filename: "30_car.jpg"}) {
		t.Fatalf("legacy photo: %+v, %v", ref, err)
	}
	rows, total, err := s.ListMotionEvents(ctx, guest, 1, RuntimeQuery{Limit: 1, Offset: 1})
	if err != nil || total != 3 || len(rows) != 1 || rows[0].ID != 21 {
		t.Fatalf("default order, scope or page wrong: rows=%+v total=%d err=%v", rows, total, err)
	}
	q := RuntimeQuery{Limit: 10, Search: []listquery.SearchTerm{{Field: "license_plate", Method: "include", Value: "%_"}}}
	rows, total, err = s.ListMotionEvents(ctx, guest, 1, q)
	if err != nil || total != 1 || len(rows) != 1 || rows[0].ID != 20 || rows[0].BBoxX == nil || *rows[0].BBoxX != 2 || rows[0].NotifiedUserIDs == nil || *rows[0].NotifiedUserIDs != "[2]" {
		t.Fatalf("search/projection: rows=%+v total=%d err=%v", rows, total, err)
	}
	q.Search = []listquery.SearchTerm{{Field: "confidence", Method: "equals", Value: "0.5"}}
	q.Sort = []filtering.SortTerm{{Field: "detected_at"}}
	rows, total, err = s.ListMotionEvents(ctx, guest, 1, q)
	if err != nil || total != 2 || len(rows) != 2 || rows[0].ID != 1 || rows[1].ID != 21 {
		t.Fatalf("numeric equality/explicit sort: rows=%+v total=%d err=%v", rows, total, err)
	}
	q.Search = []listquery.SearchTerm{{Field: "detected_at", Method: "equals", Value: "NaN"}}
	var badInteger MotionSearchIntegerError
	if _, _, err := s.ListMotionEvents(ctx, guest, 1, q); !errors.As(err, &badInteger) || badInteger.Value != "NaN" {
		t.Fatalf("invalid integer: %v", err)
	}
	if _, _, err := s.ListMotionEvents(ctx, guest, 2, q); !errors.Is(err, ErrForbidden) {
		t.Fatalf("query search evaluation preceded access check: %v", err)
	}
	rows, total, err = s.ListMotionEvents(ctx, guest, 1, RuntimeQuery{Limit: 1, Offset: 3})
	if err != nil || total != 3 || rows == nil || len(rows) != 0 {
		t.Fatalf("empty page: rows=%+v total=%d err=%v", rows, total, err)
	}
	e, err := s.ReadMotionEvent(ctx, guest, 1)
	data, jsonErr := json.Marshal(e)
	if err != nil || jsonErr != nil || strings.Contains(string(data), "private") || strings.Contains(string(data), "photo_key") || strings.Contains(string(data), "photo_state") {
		t.Fatalf("storage data exposed: %s (%v, %v)", data, err, jsonErr)
	}
}
