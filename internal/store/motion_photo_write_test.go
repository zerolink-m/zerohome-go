package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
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
