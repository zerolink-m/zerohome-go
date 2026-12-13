package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func TestDatabaseStatsAccess(t *testing.T) {
	s := Store{}
	ctx := context.Background()
	for _, tc := range []struct {
		p    Principal
		want error
	}{
		{Principal{UserID: 1, Role: "user"}, ErrForbidden},
		{Principal{Role: "admin"}, ErrForbidden},
		{Principal{UserID: 1, Role: "admin"}, ErrNoDB},
	} {
		_, usersErr := s.ReadUserStats(ctx, tc.p, time.Time{})
		_, camerasErr := s.ReadCameraStats(ctx, tc.p)
		_, motionErr := s.ReadMotionStats(ctx, tc.p, time.Time{})
		if usersErr != tc.want || camerasErr != tc.want || motionErr != tc.want {
			t.Fatalf("principal %v: got %v, %v, %v; want %v", tc.p, usersErr, camerasErr, motionErr, tc.want)
		}
	}
}

func TestRecordingStatsCameraIDs(t *testing.T) {
	root := t.TempDir()
	other := t.TempDir()
	ctx := context.Background()
	admin := Principal{UserID: 1, Role: "admin"}
	row := func(id int64, path string) []driver.Value {
		return []driver.Value{id, `{"local":{"path":"` + path + `"}}`}
	}
	query := step{kind: "query", query: `SELECT id, LEFT(record_metadata, 65537) FROM cams
		WHERE record = 1 AND connection_resource_id IS NULL AND record_metadata IS NOT NULL LIMIT ?`, args: []any{int64(recordingStatsCameraLimit + 1)}}
	query.data = [][]driver.Value{row(1, root+"/1"), row(2, root+"/1"), row(3, root+"/x/../3"), row(4, other+"/4"), row(5, root+"/5/"), {int64(6), `{}`}, {int64(7), `bad`}, row(8, root+"/8")}
	s := testStore(t, query)
	for _, p := range []Principal{{Role: "admin"}, {UserID: 1, Role: "user"}} {
		if _, err := s.ReadRecordingStatsCameraIDs(ctx, p, root); err != ErrForbidden {
			t.Fatal(err)
		}
	}
	if _, err := s.ReadRecordingStatsCameraIDs(ctx, admin, ""); err != ErrRecordingNotConfigured {
		t.Fatal(err)
	}
	ids, err := s.ReadRecordingStatsCameraIDs(ctx, admin, root)
	if err != nil || !reflect.DeepEqual(ids, []int64{1, 8}) {
		t.Fatalf("IDs %v, %v", ids, err)
	}
	for len(query.data) <= recordingStatsCameraLimit {
		query.data = append(query.data, row(9, ""))
	}
	if ids, err := testStore(t, query).ReadRecordingStatsCameraIDs(ctx, admin, root); err == nil || ids != nil {
		t.Fatalf("partial IDs %v, %v", ids, err)
	}
}

func TestMotionStatsRollbackOnBreakdownFailure(t *testing.T) {
	cutoff := time.Unix(1_700_000_000, 0)
	args := []any{cutoff.Unix()}
	failure := errors.New("breakdown query failed")
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT COUNT(*), COALESCE(AVG(confidence), 0), COUNT(license_plate) FROM motion_events WHERE detected_at >= ?`,
			args: args, data: [][]driver.Value{{int64(1), 0.75, int64(0)}}},
		step{kind: "query", query: `SELECT object_type, COUNT(*) FROM motion_events WHERE detected_at >= ? GROUP BY object_type`, args: args, err: failure},
		step{kind: "rollback"},
	)
	got, err := s.ReadMotionStats(context.Background(), Principal{UserID: 1, Role: "admin"}, cutoff)
	if !errors.Is(err, failure) || !reflect.DeepEqual(got, MotionStats{}) {
		t.Fatalf("motion stats returned partial results: %+v, %v", got, err)
	}
}

// Like the other MySQL store tests, use a dedicated test database and only
// connection-local temporary tables.
func TestDatabaseStatsMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to run against MySQL")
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
	s := Store{DB: db}
	admin := Principal{UserID: 1, Role: "admin"}
	now := time.Unix(1_700_000_000, 0)
	since := now.Add(-6 * time.Hour)
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, ddl := range []string{
		`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY)`,
		`CREATE TEMPORARY TABLE sessions (id INT PRIMARY KEY, last_seen BIGINT NOT NULL)`,
		`CREATE TEMPORARY TABLE sharings (id INT PRIMARY KEY)`,
		`CREATE TEMPORARY TABLE cams (id INT PRIMARY KEY, enabled INT, onvif_enabled INT, onvif_ptz_enabled INT,
			record INT, connection_resource_id INT)`,
		`CREATE TEMPORARY TABLE motion_events (id BIGINT PRIMARY KEY AUTO_INCREMENT, cam_id INT NOT NULL,
			detected_at BIGINT NOT NULL, object_type ENUM('person','dog','cat','car') NOT NULL,
			confidence FLOAT NOT NULL, license_plate VARCHAR(20))`,
	} {
		exec(ddl)
	}
	check := func(wantUsers UserStats, wantCameras CameraStats, wantMotion MotionStats) {
		t.Helper()
		if got, err := s.ReadUserStats(ctx, admin, now); err != nil || got != wantUsers {
			t.Errorf("users = %+v, %v; want %+v", got, err, wantUsers)
		}
		if got, err := s.ReadCameraStats(ctx, admin); err != nil || got != wantCameras {
			t.Errorf("cameras = %+v, %v; want %+v", got, err, wantCameras)
		}
		if got, err := s.ReadMotionStats(ctx, admin, since); err != nil || !reflect.DeepEqual(got, wantMotion) {
			t.Errorf("motion = %+v, %v; want %+v", got, err, wantMotion)
		}
	}
	check(UserStats{}, CameraStats{}, MotionStats{EventsByObject: map[string]int64{}, TopCameras: []MotionCameraStats{}})

	exec(`INSERT INTO users VALUES (1), (2), (3)`)
	exec(`INSERT INTO sessions VALUES (1, ?), (2, ?), (3, ?), (4, ?)`,
		idleCutoff(now)-1, idleCutoff(now), idleCutoff(now)+1, now.Unix())
	exec(`INSERT INTO sharings VALUES (1), (2)`)
	// Recording counts local cameras even when disabled; provider-backed cameras
	// do not count as recording. The flag checks are exact equality with 1.
	exec(`INSERT INTO cams VALUES (1,1,1,0,1,NULL), (2,1,0,0,1,42), (3,0,1,1,1,NULL), (4,2,2,2,2,NULL)`)
	const motionInsert = `INSERT INTO motion_events (cam_id, detected_at, object_type, confidence, license_plate) VALUES (?, ?, ?, ?, ?)`
	exec(motionInsert, 1, since.Unix()-1, "dog", 1, "excluded")
	for cam := 1; cam <= 12; cam++ {
		exec(motionInsert, cam, since.Unix(), "person", 0.75, nil)
	}
	exec(motionInsert, 12, now.Unix(), "car", 0.5, "value_not_returned")
	exec(motionInsert, 12, now.Unix(), "car", 0.5, "") // Non-NULL still counts.
	wantTop := []MotionCameraStats{{CameraID: 12, Events: 3}}
	for cam := int64(1); cam <= 9; cam++ {
		wantTop = append(wantTop, MotionCameraStats{CameraID: cam, Events: 1})
	}
	check(UserStats{TotalUsers: 3, ActiveSessions: 2, ActiveShares: 2},
		CameraStats{Total: 4, Enabled: 2, Disabled: 2, ONVIFEnabled: 2, PTZEnabled: 1, RecordingEnabled: 2},
		MotionStats{TotalEvents: 14, EventsByObject: map[string]int64{"person": 12, "car": 2}, AvgConfidence: 10.0 / 14,
			LicensePlatesDetected: 2, TopCameras: wantTop})
}
