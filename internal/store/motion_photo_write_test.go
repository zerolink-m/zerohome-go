package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

var photoWriteFixture = MotionWriteResult{EventID: 41, JobID: 42, PhotoKey: "motion/11/fixture.jpg"}

func TestFinalizeMotionPhoto(t *testing.T) {
	cause := errors.New("synthetic confidential driver error")
	for _, tc := range []struct {
		name               string
		state              MotionPhotoState
		affected           int64
		execErr, commitErr error
		want               bool
		wantErr            error
	}{
		{name: "ready", state: MotionPhotoReady, affected: 1, want: true},
		{name: "failed", state: MotionPhotoFailed, affected: 1, want: true},
		{name: "fenced out", state: MotionPhotoReady},
		{name: "update error", state: MotionPhotoReady, execErr: cause, wantErr: ErrMotionWriteDB},
		{name: "unexpected affected count", state: MotionPhotoReady, affected: 2, wantErr: ErrMotionWriteDB},
		{name: "ambiguous commit", state: MotionPhotoReady, affected: 1, commitErr: cause, wantErr: ErrMotionWriteDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := step{kind: "rollback"}
			if tc.affected == 1 && tc.execErr == nil {
				end = step{kind: "commit", err: tc.commitErr}
			}
			s := testStore(t, step{kind: "begin"}, step{
				kind: "exec", query: updateMotionPhotoState, affected: tc.affected, err: tc.execErr,
				args: []any{string(tc.state), int64(41), int64(11), "fixture.jpg", photoWriteFixture.PhotoKey},
			}, end)
			got, err := s.FinalizeMotionPhoto(context.Background(), 11, photoWriteFixture, tc.state)
			if got != tc.want || err != tc.wantErr {
				t.Fatalf("FinalizeMotionPhoto = (%t, %v); want (%t, %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestMotionPhotoWriteValidation(t *testing.T) {
	ctx, s := context.Background(), testStore(t)
	for _, tc := range []struct {
		cam, event int64
		key        string
	}{
		{0, 41, "motion/0/fixture.jpg"}, {11, 0, photoWriteFixture.PhotoKey},
		{11, 41, "motion/12/fixture.jpg"}, {11, 41, "motion/011/fixture.jpg"},
		{11, 41, "motion/11/../fixture.jpg"}, {11, 41, "motion/11/.hidden"}, {11, 41, ""},
	} {
		w := MotionWriteResult{EventID: tc.event, PhotoKey: tc.key}
		if ok, err := s.FinalizeMotionPhoto(ctx, tc.cam, w, MotionPhotoReady); ok || err != ErrInvalidMotionPhoto {
			t.Fatalf("invalid finalizer reference %+v accepted: %t, %v", tc, ok, err)
		}
		if ok, err := s.CanDiscardMotionPhoto(ctx, tc.cam, w); ok || err != ErrInvalidMotionPhoto {
			t.Fatalf("invalid discard reference %+v accepted: %t, %v", tc, ok, err)
		}
	}
	for _, state := range []MotionPhotoState{"", "uploading", "READY"} {
		if ok, err := s.FinalizeMotionPhoto(ctx, 11, photoWriteFixture, state); ok || err != ErrInvalidMotionPhoto {
			t.Fatalf("invalid state %q accepted: %t, %v", state, ok, err)
		}
	}
}

func TestRecoverQuiescedMotionPhoto(t *testing.T) {
	ctx := context.Background()
	const detectedAt int64 = 123
	args := []any{"failed", int64(41), int64(11), "fixture.jpg", photoWriteFixture.PhotoKey, detectedAt}
	for _, tc := range []struct {
		name     string
		affected int64
		end      step
		wantErr  error
	}{
		{name: "recovered", affected: 1, end: step{kind: "commit"}},
		{name: "no match", end: step{kind: "rollback"}},
		{name: "ambiguous commit", affected: 1, end: step{kind: "commit", err: errors.New("private driver error")}, wantErr: ErrMotionWriteDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, step{kind: "begin"},
				step{kind: "exec", query: recoverQuiescedMotionPhoto, args: args, affected: tc.affected}, tc.end)
			if ok, err := s.RecoverQuiescedMotionPhoto(ctx, 11, photoWriteFixture, detectedAt); ok != (tc.affected == 1 && tc.wantErr == nil) || err != tc.wantErr {
				t.Fatalf("recovery returned (%t, %v)", ok, err)
			}
		})
	}

	s := testStore(t) // Invalid references must not reach SQL.
	for _, tc := range []struct {
		cameraID, detectedAt int64
		ref                  MotionWriteResult
	}{
		{11, 0, photoWriteFixture}, {11, -1, photoWriteFixture},
		{12, detectedAt, photoWriteFixture}, {11, detectedAt, MotionWriteResult{PhotoKey: photoWriteFixture.PhotoKey}},
		{11, detectedAt, MotionWriteResult{EventID: 41, PhotoKey: "motion/11/../fixture.jpg"}},
	} {
		if ok, err := s.RecoverQuiescedMotionPhoto(ctx, tc.cameraID, tc.ref, tc.detectedAt); ok || err != ErrInvalidMotionPhoto {
			t.Fatalf("invalid recovery reference %+v returned (%t, %v)", tc, ok, err)
		}
	}
	if ok, err := (Store{}).RecoverQuiescedMotionPhoto(ctx, 11, photoWriteFixture, detectedAt); ok || err != ErrNoDB {
		t.Fatalf("recovery without DB returned (%t, %v)", ok, err)
	}
}

func TestRecoverQuiescedMotionPhotoMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_MOTION_RECOVERY_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_MOTION_RECOVERY_TEST_MYSQL_DSN to an isolated scratch database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("could not open scratch database")
	}
	defer db.Close()
	// Use one session so the fixture and all statements see only its temporary table.
	db.SetMaxOpenConns(1)
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TEMPORARY TABLE motion_events (
		id BIGINT PRIMARY KEY, cam_id INT NOT NULL, detected_at BIGINT NOT NULL,
		photo_filename VARCHAR(255) NOT NULL, photo_key VARCHAR(255), photo_state VARCHAR(16)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci`)
	exec(`INSERT INTO motion_events VALUES
		(41, 11, 123, 'fixture.jpg', 'motion/11/fixture.jpg', 'uploading'),
		(42, 12, 123, 'fixture.jpg', 'motion/11/fixture.jpg', 'uploading'),
		(43, 11, 123, 'fixture.jpg', 'motion/11/fixture.jpg', 'ready'),
		(44, 11, 123, 'fixture.jpg', 'motion/11/fixture.jpg', 'failed'),
		(45, 11, 123, 'fixture.jpg', NULL, NULL),
		(46, 11, 123, 'Fixture.jpg', 'motion/11/fixture.jpg', 'uploading'),
		(47, 11, 123, 'fixture.jpg', 'motion/11/Fixture.jpg', 'uploading'),
		(48, 11, 123, 'fixture.jpg', 'motion/11/fixture.jpg', 'UPLOADING'),
		(49, 11, 123, 'fixture.jpg', 'motion/11/fixture.jpg', 'uploading')`)
	s := Store{DB: db}
	recover := func(id, cam, ts int64, key string, want bool) {
		t.Helper()
		if ok, err := s.RecoverQuiescedMotionPhoto(ctx, cam, MotionWriteResult{EventID: id, PhotoKey: key}, ts); ok != want || err != nil {
			t.Fatalf("recovery of %d returned (%t, %v); want (%t, nil)", id, ok, err, want)
		}
	}
	key := photoWriteFixture.PhotoKey
	recover(41, 11, 124, key, false) // Stale observation of the timestamp.
	recover(41, 12, 123, "motion/12/fixture.jpg", false)
	for _, id := range []int64{42, 43, 44, 45, 46, 47, 48, 50} {
		recover(id, 11, 123, key, false)
	}
	recover(41, 11, 123, key, true)
	recover(41, 11, 123, key, false) // Repeat is a no-op.
	if ok, err := s.FinalizeMotionPhoto(ctx, 11, photoWriteFixture, MotionPhotoReady); ok || err != nil {
		t.Fatalf("finalizer rewrote recovered event: (%t, %v)", ok, err)
	}
	for i, want := range []sql.NullString{
		{String: "failed", Valid: true}, {String: "uploading", Valid: true}, {String: "ready", Valid: true},
		{String: "failed", Valid: true}, {}, {String: "uploading", Valid: true},
		{String: "uploading", Valid: true}, {String: "UPLOADING", Valid: true}, {String: "uploading", Valid: true},
	} {
		id := 41 + i
		var state sql.NullString
		if err := db.QueryRowContext(ctx, `SELECT photo_state FROM motion_events WHERE id = ?`, id).Scan(&state); err != nil || state != want {
			t.Fatalf("event %d state = (%+v, %v); want %+v", id, state, err, want)
		}
	}
}

func TestCanDiscardMotionPhoto(t *testing.T) {
	row := func(cam int64, filename string, key, state driver.Value) [][]driver.Value {
		return [][]driver.Value{{cam, filename, key, state}}
	}
	key := photoWriteFixture.PhotoKey
	for _, tc := range []struct {
		name     string
		data     [][]driver.Value
		queryErr error
		want     bool
		wantErr  error
	}{
		{name: "row deleted", want: true},
		{name: "key replaced", data: row(11, "FIXTURE.jpg", "motion/11/FIXTURE.jpg", "ready"), want: true},
		{name: "legacy reference", data: row(11, "fixture.jpg", nil, nil), want: true},
		{name: "already failed", data: row(11, "fixture.jpg", key, "failed"), want: true},
		{name: "ready", data: row(11, "fixture.jpg", key, "ready")},
		{name: "uploading", data: row(11, "fixture.jpg", key, "uploading")},
		{name: "null state", data: row(11, "fixture.jpg", key, nil)},
		{name: "same key but changed reference", data: row(12, "other.jpg", key, "failed")},
		{name: "read failure", queryErr: errors.New("private driver error"), wantErr: ErrMotionWriteDB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, step{kind: "begin"},
				step{kind: "query", query: readMotionPhotoForDiscard, args: []any{photoWriteFixture.EventID}, data: tc.data, err: tc.queryErr},
				step{kind: "rollback"})
			got, err := s.CanDiscardMotionPhoto(context.Background(), 11, photoWriteFixture)
			if got != tc.want || err != tc.wantErr {
				t.Fatalf("CanDiscardMotionPhoto = (%t, %v); want (%t, %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
