package motion

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var photoResult = store.MotionWriteResult{EventID: 1, JobID: 2, PhotoKey: "motion/3/photo.jpg"}
var photoDetection = store.MotionDetection{DetectedAt: 1_700_000_000, ObjectType: "person", Confidence: 0.8, ObjectSize: 0.1, X: 1, Y: 2, Width: 3, Height: 4}

type photoStoreStub struct {
	persist  func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error)
	finalize func(context.Context, int64, store.MotionWriteResult, store.MotionPhotoState) (bool, error)
	discard  func(context.Context, int64, store.MotionWriteResult) (bool, error)
}

func (s photoStoreStub) PersistMotionDetection(ctx context.Context, cameraID int64, d store.MotionDetection) (store.MotionWriteResult, error) {
	return s.persist(ctx, cameraID, d)
}
func (s photoStoreStub) FinalizeMotionPhoto(ctx context.Context, cameraID int64, out store.MotionWriteResult, state store.MotionPhotoState) (bool, error) {
	return s.finalize(ctx, cameraID, out, state)
}
func (s photoStoreStub) CanDiscardMotionPhoto(ctx context.Context, cameraID int64, out store.MotionWriteResult) (bool, error) {
	return s.discard(ctx, cameraID, out)
}

type localPhotoStub struct {
	put    func(string, []byte) error
	delete func(string) error
}

func (s localPhotoStub) Put(key string, data []byte) error { return s.put(key, data) }
func (s localPhotoStub) Delete(key string) error           { return s.delete(key) }

func TestSavePhoto(t *testing.T) {
	putErr := errors.New("synthetic disk error")
	for _, tc := range []struct {
		name           string
		failPuts       int
		noMatch, noJob bool
		persistErr     error
		wantSteps      []string
		wantState      store.MotionPhotoState
	}{
		{name: "first put succeeds", wantSteps: []string{"commit event", "put", "ready"}, wantState: store.MotionPhotoReady},
		{name: "no job needed", noJob: true, wantSteps: []string{"commit event", "put", "ready"}, wantState: store.MotionPhotoReady},
		{name: "second put succeeds", failPuts: 1, wantSteps: []string{"commit event", "put", "put", "ready"}, wantState: store.MotionPhotoReady},
		{name: "both puts fail", failPuts: 2, wantSteps: []string{"commit event", "put", "put", "failed"}, wantState: store.MotionPhotoFailed},
		{name: "no match", noMatch: true, wantSteps: []string{"commit event"}},
		{name: "insert failed", persistErr: store.ErrMotionWriteDB, wantSteps: []string{"commit event"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var steps []string
			var puts int
			want := photoResult
			if tc.noJob {
				want.JobID = 0
			}
			if tc.noMatch || tc.persistErr != nil {
				want = store.MotionWriteResult{}
			}
			jpeg := []byte{0xff, 0xd8, 0xff, 0xd9}
			db := photoStoreStub{
				persist: func(_ context.Context, cam int64, d store.MotionDetection) (store.MotionWriteResult, error) {
					steps = append(steps, "commit event")
					if cam != 3 || d != photoDetection {
						t.Fatal("persistence input changed")
					}
					return want, tc.persistErr
				},
				finalize: func(_ context.Context, cam int64, out store.MotionWriteResult, state store.MotionPhotoState) (bool, error) {
					steps = append(steps, string(state))
					if cam != 3 || out != want {
						t.Fatal("finalization reference changed")
					}
					return true, nil
				},
			}
			photos := localPhotoStub{put: func(key string, data []byte) error {
				steps = append(steps, "put")
				if key != want.PhotoKey || !bytes.Equal(data, jpeg) {
					t.Fatal("upload input changed")
				}
				puts++
				if puts <= tc.failPuts {
					return putErr
				}
				return nil
			}}
			got, state, err := SavePhoto(context.Background(), db, photos, 3, photoDetection, jpeg)
			if got != want || state != tc.wantState || err != tc.persistErr || !slices.Equal(steps, tc.wantSteps) {
				t.Fatalf("result = (%+v, %q, %v), steps %v; want (%+v, %q, %v), steps %v", got, state, err, steps, want, tc.wantState, tc.persistErr, tc.wantSteps)
			}
		})
	}
}

func TestSavePhotoRecovery(t *testing.T) {
	privateErr := errors.New("private storage diagnostic")
	for _, tc := range []struct {
		name                 string
		cancelOnPut, failPut bool
		finalizeErr          error
		abort                bool
		abortErr             error
		discard              bool
		checkErr             error
		deleteErr            error
		wantSteps            []string
		wantState            store.MotionPhotoState
		wantErr              error
	}{
		{name: "event deleted during upload", discard: true, wantSteps: []string{"put", "ready", "failed", "check", "delete"}, wantErr: ErrPhotoFinalizeFence},
		{name: "lost commit response preserves ready photo", finalizeErr: store.ErrMotionWriteDB, wantSteps: []string{"put", "ready", "failed", "check"}, wantErr: store.ErrMotionWriteDB},
		{name: "database unavailable preserves unverified photo", finalizeErr: store.ErrMotionWriteDB, abortErr: store.ErrMotionWriteDB, checkErr: store.ErrMotionWriteDB, wantSteps: []string{"put", "ready", "failed", "check"}, wantErr: store.ErrMotionWriteDB},
		{name: "rollback followed by fenced abort", finalizeErr: store.ErrMotionWriteDB, abort: true, wantSteps: []string{"put", "ready", "failed", "delete"}, wantState: store.MotionPhotoFailed, wantErr: store.ErrMotionWriteDB},
		{name: "cleanup error is redacted", discard: true, deleteErr: privateErr, wantSteps: []string{"put", "ready", "failed", "check", "delete"}, wantErr: ErrPhotoFinalizeFence},
		{name: "cancellation after put cleans up", cancelOnPut: true, abort: true, wantSteps: []string{"put", "failed", "delete"}, wantState: store.MotionPhotoFailed, wantErr: context.Canceled},
		{name: "cancellation after failed put skips retry", cancelOnPut: true, failPut: true, abort: true, wantSteps: []string{"put", "failed"}, wantState: store.MotionPhotoFailed, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var steps []string
			db := photoStoreStub{
				persist: func(context.Context, int64, store.MotionDetection) (store.MotionWriteResult, error) {
					return photoResult, nil
				},
				finalize: func(ctx context.Context, _ int64, _ store.MotionWriteResult, state store.MotionPhotoState) (bool, error) {
					steps = append(steps, string(state))
					if state == store.MotionPhotoFailed {
						if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
							t.Fatal("recovery lacks a live bounded context")
						}
						return tc.abort, tc.abortErr
					}
					return false, tc.finalizeErr
				},
				discard: func(context.Context, int64, store.MotionWriteResult) (bool, error) {
					steps = append(steps, "check")
					return tc.discard, tc.checkErr
				},
			}
			photos := localPhotoStub{
				put: func(string, []byte) error {
					steps = append(steps, "put")
					if tc.cancelOnPut {
						cancel()
					}
					if tc.failPut {
						return privateErr
					}
					return nil
				},
				delete: func(key string) error {
					steps = append(steps, "delete")
					if key != photoResult.PhotoKey {
						t.Fatal("cleanup used a different key")
					}
					return tc.deleteErr
				},
			}
			got, state, err := SavePhoto(ctx, db, photos, 3, photoDetection, []byte("JPEG"))
			if got != photoResult || state != tc.wantState || !errors.Is(err, tc.wantErr) || errors.Is(err, privateErr) ||
				errors.Is(err, ErrPhotoCleanup) != (tc.deleteErr != nil) || !slices.Equal(steps, tc.wantSteps) {
				t.Fatalf("result = (%+v, %q, %v), steps %v; want (%+v, %q, %v), steps %v", got, state, err, steps, photoResult, tc.wantState, tc.wantErr, tc.wantSteps)
			}
		})
	}
}

func TestSavePhotoEarlyExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		jpeg []byte
		want error
	}{
		{context.Background(), nil, ErrInvalidPhotoUpload},
		{ctx, []byte("JPEG"), context.Canceled},
	} {
		if got, state, err := SavePhoto(tc.ctx, photoStoreStub{}, localPhotoStub{}, 3, photoDetection, tc.jpeg); got != (store.MotionWriteResult{}) || state != "" || err != tc.want {
			t.Fatalf("unexpected result: %+v, %q, %v", got, state, err)
		}
	}
}
