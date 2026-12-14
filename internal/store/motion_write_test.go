package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

var motionDetectionFixture = MotionDetection{
	DetectedAt: 1_700_000_000, ObjectType: "car", Confidence: 0.6, ObjectSize: 0.02,
	X: 0, Y: 4, Width: 32, Height: 25, LicensePlate: "TEST123",
}

func TestPersistMotionDetectionValidation(t *testing.T) {
	s := Store{}
	for name, mutate := range map[string]func(*MotionDetection){
		"missing timestamp":     func(d *MotionDetection) { d.DetectedAt = 0 },
		"timestamp overflow":    func(d *MotionDetection) { d.DetectedAt = math.MaxInt64 },
		"unknown type":          func(d *MotionDetection) { d.ObjectType = "face" },
		"confidence NaN":        func(d *MotionDetection) { d.Confidence = math.NaN() },
		"size infinity":         func(d *MotionDetection) { d.ObjectSize = math.Inf(1) },
		"confidence range":      func(d *MotionDetection) { d.Confidence = 1.1 },
		"size range":            func(d *MotionDetection) { d.ObjectSize = -0.1 },
		"negative origin":       func(d *MotionDetection) { d.Y = -1 },
		"empty box":             func(d *MotionDetection) { d.Width = 0 },
		"overflowing box":       func(d *MotionDetection) { d.Height = math.MaxInt32 },
		"plate on other object": func(d *MotionDetection) { d.ObjectType = "cat" },
		"plate control":         func(d *MotionDetection) { d.LicensePlate = "bad\nplate" },
		"plate UTF-8":           func(d *MotionDetection) { d.LicensePlate = "\xff" },
		"plate length":          func(d *MotionDetection) { d.LicensePlate = strings.Repeat("Ж", 21) },
	} {
		t.Run(name, func(t *testing.T) {
			d := motionDetectionFixture
			mutate(&d)
			if result, err := s.PersistMotionDetection(context.Background(), 1, d); result != (MotionWriteResult{}) || err != ErrInvalidMotionDetection {
				t.Fatalf("invalid input: result = %+v, error = %v", result, err)
			}
		})
	}
	for _, id := range []int64{-1, 0, math.MaxInt32 + 1} {
		if _, err := s.PersistMotionDetection(context.Background(), id, motionDetectionFixture); err != ErrInvalidMotionDetection {
			t.Fatalf("invalid camera: %v", err)
		}
	}
	if _, err := s.PersistMotionDetection(context.Background(), 1, motionDetectionFixture); err != ErrNoDB {
		t.Fatalf("nil DB: %v", err)
	}
}

func TestPersistMotionDetectionNoWrite(t *testing.T) {
	const id, owner = int64(11), int64(7)
	camera := step{kind: "query", query: lockMotionWriteCamera, args: []any{id}, data: [][]driver.Value{{owner, "fixture"}}}
	missing := camera
	missing.data = nil
	d := motionDetectionFixture
	prefs := step{kind: "query", query: selectMotionWritePreferences + `car = 1 ORDER BY u.id FOR SHARE`, args: []any{id, d.Confidence, d.ObjectSize, owner}}
	failed := prefs
	cause := errors.New("synthetic sensitive value")
	failed.err = cause
	for _, tc := range []struct {
		name  string
		steps []step
		want  error
	}{
		{"ineligible camera", []step{missing}, ErrMotionCameraIneligible},
		{"no preference matches", []step{camera, prefs}, nil},
		{"preference query failure", []step{camera, failed}, ErrMotionWriteDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append([]step{{kind: "begin"}}, tc.steps...)
			s := testStore(t, append(steps, step{kind: "rollback"})...)
			result, err := s.PersistMotionDetection(context.Background(), id, d)
			if result != (MotionWriteResult{}) || err != tc.want || errors.Is(err, cause) {
				t.Fatalf("result = %+v, error = %v; want %v", result, err, tc.want)
			}
		})
	}
}

type motionInsertResult int64

func (r motionInsertResult) LastInsertId() (int64, error) { return int64(r), nil }
func (r motionInsertResult) RowsAffected() (int64, error) { return 1, nil }

type motionInsertScript struct {
	*script
	key string
}

func (s *motionInsertScript) Connect(context.Context) (driver.Conn, error) { return s, nil }

func (s *motionInsertScript) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s.t.Helper()
	switch query {
	case insertMotionEvent:
		filename, _ := args[6].Value.(string)
		s.key, _ = args[7].Value.(string)
		if filename == "" || s.key != "motion/11/"+filename {
			s.t.Fatal("event photo key escaped camera scope")
		}
		args[6].Value, args[7].Value = "generated filename", "generated key"
	case insertMotionNotification:
		if s.key == "" || args[2].Value != s.key {
			s.t.Fatal("job did not reference the event photo key")
		}
		args[2].Value = "generated key"
	}
	step := s.next("exec", query, args)
	return motionInsertResult(step.affected), step.err
}

func TestPersistMotionDetectionTransaction(t *testing.T) {
	const id, owner = int64(11), int64(7)
	d := motionDetectionFixture
	camera := step{kind: "query", query: lockMotionWriteCamera, args: []any{id}, data: [][]driver.Value{{owner, "Test camera"}}}
	prefs := step{kind: "query", query: selectMotionWritePreferences + `car = 1 ORDER BY u.id FOR SHARE`,
		args: []any{id, d.Confidence, d.ObjectSize, owner}, data: [][]driver.Value{{owner, true, true}}}
	event := step{kind: "exec", query: insertMotionEvent, affected: 41,
		args: []any{id, d.DetectedAt, d.ObjectType, d.Confidence, d.ObjectSize, d.LicensePlate, "generated filename", "generated key", d.X, d.Y, d.Width, d.Height, `[7]`}}
	msg := "\U0001f697 Обнаружен машина на камере \"Test camera\"\n\nВремя: " + time.Unix(d.DetectedAt, 0).Format("02.01.2006 15:04:05") +
		"\nУверенность: 60%\nНомер машины: TEST123"
	job := step{kind: "exec", query: insertMotionNotification, affected: 42, args: []any{id, msg, "generated key",
		`{"object_type":"car","user_ids":[7]}`, d.DetectedAt, d.DetectedAt, d.DetectedAt}}
	cause := errors.New("synthetic sensitive value")
	failedJob := job
	failedJob.err = cause
	for _, tc := range []struct {
		name     string
		job, end step
		wantErr  error
	}{
		{"commit both", job, step{kind: "commit"}, nil},
		{"job failure rolls back", failedJob, step{kind: "rollback"}, ErrMotionWriteDB},
		{"commit failure withholds IDs", job, step{kind: "commit", err: cause}, ErrMotionWriteDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &motionInsertScript{script: &script{t: t, steps: []step{{kind: "begin"}, camera, prefs, event, tc.job, tc.end}}}
			db := sql.OpenDB(script)
			defer db.Close()
			var want MotionWriteResult
			got, err := (Store{DB: db}).PersistMotionDetection(context.Background(), id, d)
			if tc.wantErr == nil {
				want = MotionWriteResult{EventID: 41, JobID: 42, PhotoKey: script.key}
			}
			if got != want || err != tc.wantErr || len(script.steps) != 0 {
				t.Fatalf("result = %+v, error = %v; want %+v, %v; remaining steps: %d", got, err, want, tc.wantErr, len(script.steps))
			}
		})
	}
}

// Uses session-local fixtures only. Use a disposable MySQL 8.4 schema.
func TestPersistMotionDetectionMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_TEST_MYSQL_DSN to an isolated scratch database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("open scratch database")
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TEMPORARY TABLE users (id INT PRIMARY KEY, role VARCHAR(16), email VARCHAR(255), motion_detection_allowed SMALLINT) COLLATE utf8mb4_0900_ai_ci`)
	exec(`CREATE TEMPORARY TABLE cams (id INT PRIMARY KEY, owner INT, name VARCHAR(255), enabled SMALLINT, connection_resource_id INT, motion_paused BOOLEAN DEFAULT FALSE)`)
	exec(`CREATE TEMPORARY TABLE invitations (device_type VARCHAR(16), device_id INT, status VARCHAR(16), email VARCHAR(255), recipient_id INT, INDEX (device_type, device_id)) COLLATE utf8mb4_0900_ai_ci`)
	exec(`CREATE TEMPORARY TABLE push_settings (
		user_id INT, device_type ENUM('cams','switches'), device_id INT, enabled SMALLINT DEFAULT 1,
		motion_detection_enabled SMALLINT DEFAULT 1, motion_min_confidence FLOAT DEFAULT 0.6, motion_min_object_size FLOAT DEFAULT 0.02,
		motion_detect_car SMALLINT DEFAULT 1, motion_detect_cat SMALLINT DEFAULT 0, motion_license_plate_ocr SMALLINT DEFAULT 0,
		UNIQUE (user_id, device_type, device_id), INDEX (device_type, device_id))`)
	exec(`CREATE TEMPORARY TABLE motion_events (id BIGINT PRIMARY KEY AUTO_INCREMENT, cam_id INT, detected_at BIGINT,
		object_type ENUM('person','dog','cat','car'), confidence FLOAT, object_size FLOAT, license_plate VARCHAR(20),
		photo_filename VARCHAR(255) NOT NULL, photo_key VARCHAR(255), photo_state VARCHAR(16),
		bbox_x INT, bbox_y INT, bbox_width INT, bbox_height INT, notified_user_ids TEXT) ENGINE=InnoDB`)
	exec(`CREATE TEMPORARY TABLE notification_jobs (id BIGINT PRIMARY KEY AUTO_INCREMENT, kind VARCHAR(32), device_type VARCHAR(16),
		device_id INT, message TEXT NOT NULL, photo_key VARCHAR(255), payload JSON, state VARCHAR(16), attempts INT,
		available_at BIGINT, claimed_by VARCHAR(64), claimed_generation BIGINT, created_at BIGINT, updated_at BIGINT) ENGINE=InnoDB`)
	exec(`INSERT INTO users VALUES (1,'user','owner@example.test',1),(2,'admin','admin@example.test',0),
		(3,'user','Guest@example.test',0),(4,'user','pending@example.test',0),(5,'user','othercam@example.test',0),
		(6,'user','size@example.test',0),(7,'user','confidence@example.test',0),(8,'user','type@example.test',0),
		(9,'user','disabled@example.test',0),(10,'user','muted@example.test',0),(11,'user','accenté@example.test',0)`)
	exec(`INSERT INTO cams VALUES (21,1,'',1,NULL,FALSE),(22,1,'other',1,NULL,FALSE),(23,1,'disabled',0,NULL,FALSE),
		(24,1,'connected',1,5,FALSE),(25,1,'paused',1,NULL,TRUE),(26,4,'no permission',1,NULL,FALSE),(27,99,'no owner',1,NULL,FALSE)`)
	exec(`INSERT INTO invitations VALUES ('cams',21,'accepted','guest@example.test',3), ('cams',21,'accepted','othercam@example.test',4)`)
	exec(`INSERT INTO invitations (device_type,device_id,status,email) VALUES
		('cams',21,'pending','pending@example.test'), ('cams',22,'accepted','othercam@example.test'),
		('cams',21,'accepted','size@example.test'), ('cams',21,'accepted','confidence@example.test'),
		('cams',21,'accepted','type@example.test'), ('cams',21,'accepted','disabled@example.test'),
		('cams',21,'accepted','muted@example.test'), ('cams',21,'accepted','accente@example.test'),
		('connections',21,'accepted','othercam@example.test')`)
	exec(`INSERT INTO push_settings (user_id, device_type, device_id) VALUES (1,'cams',21),(2,'cams',21),(3,'cams',21),(4,'cams',21),
		(5,'cams',21),(6,'cams',21),(7,'cams',21),(8,'cams',21),(9,'cams',21),(10,'cams',21),(11,'cams',21),
		(1,'switches',22),(2,'cams',23),(2,'cams',24),(2,'cams',25),(2,'cams',26),(2,'cams',27)`)
	exec(`UPDATE push_settings SET motion_min_object_size = 0.03 WHERE user_id = 6`)
	exec(`UPDATE push_settings SET motion_min_confidence = 0.61 WHERE user_id = 7`)
	exec(`UPDATE push_settings SET motion_detect_car = 0 WHERE user_id = 8`)
	exec(`UPDATE push_settings SET motion_detection_enabled = 0 WHERE user_id = 9`)
	exec(`UPDATE push_settings SET enabled = 0, motion_license_plate_ocr = 1 WHERE user_id = 10`)

	s, d := Store{DB: db}, motionDetectionFixture
	for _, id := range []int64{23, 24, 25, 26, 27, 999} {
		if out, err := s.PersistMotionDetection(ctx, id, d); err != ErrMotionCameraIneligible || out != (MotionWriteResult{}) {
			t.Fatalf("ineligible camera %d: %+v, %v", id, out, err)
		}
	}
	if out, err := s.PersistMotionDetection(ctx, 22, d); err != nil || out != (MotionWriteResult{}) {
		t.Fatalf("no matching preferences in camera scope: %+v, %v", out, err)
	}
	out, err := s.PersistMotionDetection(ctx, 21, d)
	if err != nil || out.EventID < 1 || out.JobID < 1 {
		t.Fatalf("event and job: %+v, %v", out, err)
	}
	var cameraID, at, x, y, w, h int64
	var object, plate, filename, key, photoState, rawIDs string
	var confidence, size float32
	err = db.QueryRowContext(ctx, `SELECT cam_id, detected_at, object_type, confidence, object_size, license_plate, photo_filename,
		photo_key, photo_state, bbox_x, bbox_y, bbox_width, bbox_height, notified_user_ids FROM motion_events WHERE id = ?`, out.EventID).
		Scan(&cameraID, &at, &object, &confidence, &size, &plate, &filename, &key, &photoState, &x, &y, &w, &h, &rawIDs)
	if err != nil || cameraID != 21 || at != d.DetectedAt || object != d.ObjectType || confidence != float32(d.Confidence) || size != float32(d.ObjectSize) ||
		plate != d.LicensePlate || !regexp.MustCompile(`^1700000000_car_[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}\.jpg$`).MatchString(filename) ||
		key != out.PhotoKey || key != "motion/21/"+filename || photoState != "uploading" || x != d.X || y != d.Y || w != d.Width || h != d.Height || rawIDs != `[1,2,3]` {
		t.Fatalf("unexpected event row: %v", err)
	}
	var kind, deviceType, message, jobKey, payload, state string
	var attempts, available, created, updated int64
	var unclaimed bool
	err = db.QueryRowContext(ctx, `SELECT kind, device_type, device_id, message, photo_key, payload, state, attempts,
		available_at, created_at, updated_at, claimed_by IS NULL AND claimed_generation IS NULL FROM notification_jobs WHERE id = ?`, out.JobID).
		Scan(&kind, &deviceType, &cameraID, &message, &jobKey, &payload, &state, &attempts, &available, &created, &updated, &unclaimed)
	if err != nil || kind != "motion" || deviceType != "cams" || cameraID != 21 || jobKey != key || state != "pending" || attempts != 0 || !unclaimed ||
		available != at || created != at || updated != at || !strings.Contains(message, `на камере "21"`) || !strings.HasSuffix(message, "\nНомер машины: TEST123") {
		t.Fatalf("unexpected queue row: %v", err)
	}
	var decoded map[string]json.RawMessage
	var ids []int64
	if json.Unmarshal([]byte(payload), &decoded) != nil || len(decoded) != 2 || string(decoded["object_type"]) != `"car"` ||
		json.Unmarshal(decoded["user_ids"], &ids) != nil || !slices.Equal(ids, []int64{1, 2, 3}) {
		t.Fatal("unexpected queue payload")
	}
	claims, err := s.ClaimNotificationJobs(ctx, "test-node", at, 1, 10)
	if err != nil || !slices.Equal(claims, []NotificationClaim{{ID: out.JobID, NodeID: "test-node", Generation: 1}}) {
		t.Fatalf("new job was not claimable: %+v, %v", claims, err)
	}

	// A job insert failure after the event insert must roll both back.
	exec(`ALTER TABLE notification_jobs ADD COLUMN force_insert_failure INT NOT NULL DEFAULT 1`)
	exec(`ALTER TABLE notification_jobs ADD UNIQUE INDEX (force_insert_failure)`)
	if out, err := s.PersistMotionDetection(ctx, 21, d); out != (MotionWriteResult{}) || err != ErrMotionWriteDB {
		t.Fatalf("failed job insert: %+v, %v", out, err)
	}
	exec(`UPDATE push_settings SET enabled = 0, motion_license_plate_ocr = 0`)
	out, err = s.PersistMotionDetection(ctx, 21, d)
	if err != nil || out.EventID < 1 || out.JobID != 0 {
		t.Fatalf("event without push recipients: %+v, %v", out, err)
	}
	var noPlate bool
	if err := db.QueryRowContext(ctx, `SELECT notified_user_ids, license_plate IS NULL FROM motion_events WHERE id = ?`, out.EventID).Scan(&rawIDs, &noPlate); err != nil || rawIDs != `[]` || !noPlate {
		t.Fatalf("muted event row: %v", err)
	}
	for table, want := range map[string]int{"motion_events": 2, "notification_jobs": 1} {
		var count int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&count); err != nil || count != want {
			t.Fatalf("%s count = %d, want %d; error = %v", table, count, want, err)
		}
	}
}
