//go:build linux

package motion

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"image"
	"image/jpeg"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Run only on a disposable MySQL database migrated by pinned Python. The
// second connection verifies event and job visibility during the upload.
func TestSavePhotoMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_MOTION_PHOTO_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_MOTION_PHOTO_TEST_MYSQL_DSN to an isolated, migrated scratch database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			t.Fatal("could not open scratch database")
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db, observer := open(), open()
	s := store.Store{DB: db}
	var revision string
	if err := db.QueryRowContext(ctx, `SELECT version_num FROM alembic_version`).Scan(&revision); err != nil || revision != "49100_device_activity" {
		t.Fatal("scratch database is not at pinned Alembic revision 49100_device_activity")
	}
	exec := func(t *testing.T, query string, args ...any) sql.Result {
		t.Helper()
		r, err := observer.ExecContext(ctx, query, args...)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	insertID := func(result sql.Result) int64 {
		t.Helper()
		id, err := result.LastInsertId()
		if err != nil || id <= 0 {
			t.Fatal("fixture insert did not return an ID")
		}
		return id
	}
	var user, cam int64
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, stmt := range []struct {
			query string
			id    int64
		}{
			{`DELETE FROM notification_jobs WHERE device_type = 'cams' AND device_id = ?`, cam},
			{`DELETE FROM motion_events WHERE cam_id = ?`, cam},
			{`DELETE FROM push_settings WHERE device_type = 'cams' AND device_id = ?`, cam},
			{`DELETE FROM cams WHERE id = ?`, cam}, {`DELETE FROM users WHERE id = ?`, user},
		} {
			if stmt.id > 0 {
				if _, err := observer.ExecContext(ctx, stmt.query, stmt.id); err != nil {
					t.Error(err)
				}
			}
		}
	})
	user = insertID(exec(t, `INSERT INTO users (name, surname, email, password, motion_detection_allowed, updated_at, added_at)
VALUES ('Test', 'Photo', ?, '', 1, 1, 1)`, rand.Text()+"@example.test"))
	cam = insertID(exec(t, `INSERT INTO cams (owner, name, enabled, port, username, password, updated_at, added_at)
VALUES (?, 'Scratch', 1, 0, '', '', 1, 1)`, user))
	d := photoDetection
	d.Confidence, d.ObjectSize = 0.875, 0.25
	var jpegData bytes.Buffer
	if err := jpeg.Encode(&jpegData, image.NewGray(image.Rect(0, 0, 4, 4)), nil); err != nil {
		t.Fatal(err)
	}
	photoRoot := t.TempDir()
	local, err := motionstore.Open(photoRoot, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	if result, state, err := SavePhoto(ctx, s, local, cam, d, jpegData.Bytes()); result != (store.MotionWriteResult{}) || state != "" || err != nil {
		t.Fatalf("no-match save = (%+v, %q, %v)", result, state, err)
	}
	exec(t, `INSERT INTO push_settings (user_id, device_type, device_id, motion_detection_enabled, created_at, updated_at)
VALUES (?, 'cams', ?, 1, 1, 1)`, user, cam)

	for _, tc := range []struct {
		name      string
		failFirst bool
		limit     bool
		deleteRow bool
		wantPuts  int
		wantState store.MotionPhotoState
		wantErr   error
	}{
		{name: "first put succeeds", wantPuts: 1, wantState: store.MotionPhotoReady},
		{name: "retry succeeds", failFirst: true, wantPuts: 2, wantState: store.MotionPhotoReady},
		{name: "local size rejection twice", limit: true, wantPuts: 2, wantState: store.MotionPhotoFailed},
		{name: "deleted event leaves no object", deleteRow: true, wantPuts: 1, wantErr: ErrPhotoFinalizeFence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backing := local
			if tc.limit {
				backing, err = motionstore.Open(photoRoot, 1)
				if err != nil {
					t.Fatal(err)
				}
				defer backing.Close()
			}
			puts := 0
			var eventID, jobID int64
			photos := localPhotoStub{delete: backing.Delete, put: func(key string, data []byte) error {
				puts++
				var filename, eventState, jobState, payload string
				var attempts int
				if err := observer.QueryRowContext(ctx, `SELECT e.id, e.photo_filename, e.photo_state, j.id, j.state, j.attempts, j.payload
FROM motion_events e JOIN notification_jobs j ON j.photo_key = e.photo_key WHERE e.photo_key = ?`, key).
					Scan(&eventID, &filename, &eventState, &jobID, &jobState, &attempts, &payload); err != nil {
					t.Fatal(err)
				}
				if !strings.HasSuffix(key, "/"+filename) || eventState != "uploading" || jobState != "pending" || attempts != 0 || strings.Contains(payload, "photo_jpeg_b64") {
					t.Fatalf("incorrect committed event and job during upload: %q, %q, %q, %d, %s", filename, eventState, jobState, attempts, payload)
				}
				if tc.failFirst && puts == 1 {
					return errors.New("synthetic first attempt failure")
				}
				if tc.deleteRow {
					exec(t, `DELETE FROM motion_events WHERE id = ?`, eventID)
				}
				return backing.Put(key, data)
			}}
			out, state, err := SavePhoto(ctx, s, photos, cam, d, jpegData.Bytes())
			if out.EventID != eventID || out.JobID != jobID || state != tc.wantState || puts != tc.wantPuts || !errors.Is(err, tc.wantErr) {
				t.Fatalf("save = (%+v, %q, %v) after %d puts", out, state, err, puts)
			}
			var jobState string
			if err := observer.QueryRowContext(ctx, `SELECT state FROM notification_jobs WHERE id = ?`, out.JobID).Scan(&jobState); err != nil || jobState != "pending" {
				t.Fatalf("job not kept pending: %q, %v", jobState, err)
			}
			var storedState string
			err = observer.QueryRowContext(ctx, `SELECT photo_state FROM motion_events WHERE id = ?`, out.EventID).Scan(&storedState)
			if (tc.deleteRow && !errors.Is(err, sql.ErrNoRows)) || (!tc.deleteRow && (err != nil || storedState != string(state))) {
				t.Fatalf("stored state = %q, %v", storedState, err)
			}
			got, err := local.Get(out.PhotoKey)
			if err != nil || (state == store.MotionPhotoReady && !bytes.Equal(got, jpegData.Bytes())) || (state != store.MotionPhotoReady && got != nil) {
				t.Fatalf("scratch photo has %d bytes in state %q: %v", len(got), state, err)
			}
			if ok, err := s.FinalizeMotionPhoto(ctx, cam, out, store.MotionPhotoFailed); ok || err != nil {
				t.Fatalf("terminal or missing row was not fenced: %t, %v", ok, err)
			}
		})
	}

	t.Run("bytewise locator and uploading fences", func(t *testing.T) {
		out, err := s.PersistMotionDetection(ctx, cam, d)
		if err != nil {
			t.Fatal(err)
		}
		wrongCam := insertID(exec(t, `INSERT INTO cams (owner, name, port, username, password, updated_at, added_at)
VALUES (?, 'Other scratch camera', 0, '', '', 1, 1)`, user))
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := observer.ExecContext(ctx, `DELETE FROM cams WHERE id = ?`, wrongCam); err != nil {
				t.Error(err)
			}
		})
		assertFenced := func() {
			t.Helper()
			if ok, err := s.FinalizeMotionPhoto(ctx, cam, out, store.MotionPhotoReady); ok || err != nil {
				t.Fatalf("changed row was not fenced: %t, %v", ok, err)
			}
		}
		for _, test := range []struct{ change, restore string }{
			{`UPDATE motion_events SET photo_key = UPPER(photo_key) WHERE id = ?`, `UPDATE motion_events SET photo_key = LOWER(photo_key) WHERE id = ?`},
			{`UPDATE motion_events SET photo_filename = UPPER(photo_filename) WHERE id = ?`, `UPDATE motion_events SET photo_filename = LOWER(photo_filename) WHERE id = ?`},
			{`UPDATE motion_events SET photo_state = 'UPLOADING' WHERE id = ?`, `UPDATE motion_events SET photo_state = 'uploading' WHERE id = ?`},
		} {
			exec(t, test.change, out.EventID)
			assertFenced()
			exec(t, test.restore, out.EventID)
		}
		exec(t, `UPDATE motion_events SET cam_id = ? WHERE id = ?`, wrongCam, out.EventID)
		assertFenced()
		exec(t, `UPDATE motion_events SET cam_id = ? WHERE id = ?`, cam, out.EventID)
		if ok, err := s.FinalizeMotionPhoto(ctx, cam, out, store.MotionPhotoFailed); !ok || err != nil {
			t.Fatalf("exact reference did not finalize: %t, %v", ok, err)
		}
	})

	t.Run("only one finalizer wins", func(t *testing.T) {
		out, err := s.PersistMotionDetection(ctx, cam, d)
		if err != nil {
			t.Fatal(err)
		}
		type result struct {
			state store.MotionPhotoState
			ok    bool
			err   error
		}
		start := make(chan struct{})
		results := make(chan result, 2)
		for _, state := range []store.MotionPhotoState{store.MotionPhotoReady, store.MotionPhotoFailed} {
			go func() {
				<-start
				ok, err := s.FinalizeMotionPhoto(ctx, cam, out, state)
				results <- result{state, ok, err}
			}()
		}
		close(start)
		a, b := <-results, <-results
		if a.err != nil || b.err != nil || a.ok == b.ok {
			t.Fatalf("expected one committed transition, got %+v and %+v", a, b)
		}
		winner := a.state
		if b.ok {
			winner = b.state
		}
		var state string
		if err := observer.QueryRowContext(ctx, `SELECT photo_state FROM motion_events WHERE id = ?`, out.EventID).Scan(&state); err != nil || state != string(winner) {
			t.Fatalf("stored %q (%v), winner %q", state, err, winner)
		}
	})
}
