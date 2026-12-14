package store

import (
	"context"
	"database/sql"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

// Use a disposable empty schema. MySQL cannot access a temporary users table
// twice in the motion selector, so that one table is not connection-local.
func TestClusterReadMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_CLUSTER_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_CLUSTER_TEST_MYSQL_DSN to a disposable empty MySQL schema")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.ExecContext(ctx, `CREATE TABLE users (id INT PRIMARY KEY, role VARCHAR(16), email VARCHAR(255), motion_detection_allowed INT)`); err != nil {
		t.Fatalf("fixture needs an empty database: %v", err)
	}
	defer func() {
		if _, err := db.ExecContext(ctx, `DROP TABLE users`); err != nil {
			t.Errorf("remove fixture users: %v", err)
		}
	}()
	for _, stmt := range []string{
		"CREATE TEMPORARY TABLE global_settings (`key` VARCHAR(128), value JSON)",
		`CREATE TEMPORARY TABLE nodes (node_id VARCHAR(64), address VARCHAR(255), heartbeat_at BIGINT, capabilities JSON, version VARCHAR(64))`,
		"CREATE TEMPORARY TABLE assignments (id BIGINT PRIMARY KEY, `function` VARCHAR(32), resource_id INT, owner_node_id VARCHAR(64), generation BIGINT, expires_at BIGINT, updated_at BIGINT, holder VARCHAR(64))",
		`CREATE TEMPORARY TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT)`,
		`CREATE TEMPORARY TABLE cams (id INT PRIMARY KEY, owner INT, address VARCHAR(255), enabled INT, connection_resource_id INT, motion_paused BOOLEAN)`,
		`CREATE TEMPORARY TABLE push_settings (device_id INT, device_type VARCHAR(16), user_id INT, motion_detection_enabled INT)`,
		`CREATE TEMPORARY TABLE invitations (device_id INT, device_type VARCHAR(16), email VARCHAR(255), status VARCHAR(16), recipient_id INT)`,
		`INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','true')`,
		`INSERT INTO nodes VALUES ('a_b', '10.0.0.1:8000', 98, '{"ingest":true,"motion":true}', '1')`,
		`INSERT INTO assignments VALUES (1,'ingest',1,'a_b',1,110,90,'PRIVATE'), (2,'ingest',2,'aXb',1,99,90,'PRIVATE')`,
		`INSERT INTO node_capabilities VALUES ('a_b','ingest',1), ('a_b','motion',NULL)`,
		`INSERT INTO users VALUES (1,'user','owner@example.test',1),(2,'user','viewer@example.test',0),(3,'user','blocked@example.test',0),(4,'admin','admin@example.test',0)`,
		`INSERT INTO cams VALUES (1,1,'camera',1,NULL,FALSE),(2,1,'camera',1,NULL,TRUE),(3,1,NULL,1,NULL,FALSE), (4,1,'camera',1,9,FALSE), (5,1,'camera',0,NULL,FALSE), (6,3,'camera',1,NULL,FALSE), (7,1,NULL,1,NULL,FALSE), (8,1,NULL,1,NULL,FALSE), (9,1,NULL,1,NULL,FALSE)`,
		`INSERT INTO push_settings VALUES (1,'cams',1,1),(2,'cams',1,1),(3,'cams',2,1),(4,'cams',1,1),(5,'cams',1,1),(6,'cams',3,1),(7,'cams',2,1),(8,'switches',1,1),(8,'cams',2,1),(9,'cams',4,1)`,
		`INSERT INTO invitations VALUES (3,'cams','VIEWER@example.test','accepted',NULL),(7,'cams','viewer@example.test','pending',2),
			(8,'cams','viewer@example.test','accepted',3)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("fixture statement failed: %v", err)
		}
	}
	s := Store{DB: db}
	got, err := s.ReadClusterStatus(ctx, clusterTestAdmin, "a_b", 100)
	if err != nil {
		t.Fatal(err)
	}
	want := []ClusterUnassigned{{"ingest", 2, "capacity_exhausted"}, {"ingest", 6, "capacity_exhausted"},
		{"motion", 1, "unowned"}, {"motion", 3, "unowned"}, {"motion", 9, "unowned"}}
	if !reflect.DeepEqual(got.Unassigned, want) {
		t.Fatalf("unassigned = %+v, want %+v", got.Unassigned, want)
	}
	rows, total, err := s.ListAssignments(ctx, clusterTestAdmin, RuntimeQuery{
		Limit: 25, Search: []listquery.SearchTerm{{Field: "owner_node_id", Method: "include", Value: "a_b"}},
	})
	if err != nil || total != 1 || len(rows) != 1 || rows[0].ResourceID != 1 {
		t.Fatalf("assignment page = %+v, total %d; %v", rows, total, err)
	}
	one, err := s.GetAssignment(ctx, clusterTestAdmin, "ingest", 2)
	if err != nil || one.OwnerNodeID == nil || *one.OwnerNodeID != "aXb" || one.ExpiresAt != 99 {
		t.Fatalf("assignment item = %+v; %v", one, err)
	}
}
