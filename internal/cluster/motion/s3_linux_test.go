package motion

import (
	"bytes"
	"context"
	"errors"
	"image/jpeg"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type photoTransport func(*http.Request) (*http.Response, error)

func (f photoTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func leasedS3Frame(t *testing.T, repo store.Store) (context.Context, motion.Frame, store.MotionDetection) {
	t.Helper()
	runner, err := worker.New(store.ClusterLeaseDBClock{Store: repo}, worker.Config{NodeID: "node", TTL: 60 * time.Second, RenewInterval: 30 * time.Second, StopTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	started := make(chan context.Context, 1)
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx, worker.Key{Function: "motion", ResourceID: 7}, worker.Hooks{
			Start: func(work context.Context, _ store.ClusterLease) error { started <- work; return nil },
			Stop:  func(context.Context, store.ClusterLease) error { return nil },
		})
	}()
	var work context.Context
	select {
	case work = <-started:
	case err := <-done:
		stop()
		t.Fatalf("worker exited: %v", err)
	case <-ctx.Done():
		stop()
		t.Fatal(ctx.Err())
	}
	t.Cleanup(func() { stop(); <-done })
	frame := motion.Frame{Width: 640, Height: 360, Pixels: make([]byte, 640*360*3)}
	for i := 2; i < len(frame.Pixels); i += 3 {
		frame.Pixels[i] = 255
	}
	d := store.MotionDetection{DetectedAt: 1, ObjectType: "person", Confidence: .9, ObjectSize: .2, Width: 200, Height: 200}
	return work, frame, d
}

func TestS3PhotoWriterMySQL(t *testing.T) {
	db, exec := privateMotionMySQL(t)
	repo := store.Store{DB: db}
	work, frame, d := leasedS3Frame(t, repo)
	ctx := t.Context()
	total := 0
	for _, tc := range []struct {
		name, state   string
		puts, deletes int
		want          error
	}{
		{"stale", "", 0, 0, worker.ErrFenced},
		{"retry", "ready", 2, 0, nil},
		{"lost", "failed", 2, 1, nil},
		{"cancel", "failed", 1, 1, context.Canceled},
		{"cleanup_error", "failed", 2, 1, motion.ErrPhotoCleanup},
		{"already_ready", "ready", 2, 0, motion.ErrPhotoFinalizeFence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, cancel := context.WithCancel(work)
			defer cancel()
			var key string
			var object []byte
			puts, deletes := 0, 0
			photos, err := motionstore.OpenS3("https://store.invalid", "photos", "fixture", "secret", "", 1<<20, photoTransport(func(r *http.Request) (*http.Response, error) {
				if r.Body != nil {
					defer r.Body.Close()
				}
				if r.Context().Err() != nil || !strings.HasPrefix(r.URL.Path, "/photos/motion/7/") || r.Header.Get("Authorization") == "" {
					t.Fatal("invalid scoped request")
				}
				if key == "" {
					key = strings.TrimPrefix(r.URL.Path, "/photos/")
				}
				if r.URL.Path != "/photos/"+key {
					t.Fatal("key changed")
				}
				var state string
				if err := db.QueryRowContext(ctx, `SELECT e.photo_state FROM motion_events e JOIN notification_jobs j ON e.photo_key=j.photo_key WHERE e.cam_id=7 AND e.photo_key=?`, key).Scan(&state); err != nil {
					t.Fatal(err)
				}
				switch r.Method {
				case http.MethodPut:
					puts++
					if state != "uploading" {
						t.Fatal(state)
					}
					data, err := io.ReadAll(r.Body)
					if err != nil || (puts > 1 && !bytes.Equal(data, object)) {
						t.Fatal("invalid retry")
					}
					object = data
					if tc.name == "cancel" {
						cancel()
						if r.Context().Err() != context.Canceled {
							t.Fatal("PUT not canceled")
						}
					}
					if tc.name == "already_ready" && puts == 2 {
						if _, err := db.ExecContext(ctx, "UPDATE motion_events SET photo_state='ready' WHERE photo_key=?", key); err != nil {
							t.Fatal(err)
						}
					}
					if tc.name != "retry" || puts == 1 {
						return nil, errors.New("lost PUT response")
					}
				case http.MethodDelete:
					deletes++
					if state != "failed" {
						t.Fatal("unsafe delete")
					}
					if tc.name == "cleanup_error" {
						return nil, errors.New("private DELETE failure")
					}
					object = nil
				default:
					t.Fatal(r.Method)
				}
				return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			write, err := S3PhotoWriter(repo, photos)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "stale" {
				exec("UPDATE assignments SET generation=generation+1")
				defer exec("UPDATE assignments SET generation=generation-1")
			}
			out, err := write(request, 7, d, frame)
			if !errors.Is(err, tc.want) || puts != tc.puts || deletes != tc.deletes || out.PhotoKey != key {
				t.Fatalf("out=%+v err=%v puts=%d deletes=%d", out, err, puts, deletes)
			}
			if tc.state != "" {
				total++
				var state string
				if err := db.QueryRowContext(ctx, `SELECT e.photo_state FROM motion_events e JOIN notification_jobs j ON j.photo_key=e.photo_key WHERE e.id=? AND j.id=? AND e.photo_key=?`, out.EventID, out.JobID, key).Scan(&state); err != nil || state != tc.state {
					t.Fatalf("state=%s: %v", state, err)
				}
			} else if out != (store.MotionWriteResult{}) {
				t.Fatal(out)
			}
			var events, jobs int
			if err := db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM motion_events),(SELECT COUNT(*) FROM notification_jobs)`).Scan(&events, &jobs); err != nil || events != total || jobs != total {
				t.Fatalf("events=%d jobs=%d: %v", events, jobs, err)
			}
			if tc.state == "ready" {
				img, err := jpeg.Decode(bytes.NewReader(object))
				if err != nil {
					t.Fatal(err)
				}
				r, g, b, _ := img.At(320, 180).RGBA()
				if img.Bounds().Dx() != 640 || img.Bounds().Dy() != 360 || r < 60000 || g > 3000 || b > 3000 {
					t.Fatal("incorrect BGR conversion")
				}
			}
		})
	}
}

func TestS3PhotoTelegramMySQL(t *testing.T) {
	db, exec := privateMotionMySQL(t)
	repo := store.Store{DB: db}
	work, frame, d := leasedS3Frame(t, repo)
	for _, name := range []string{"deliver", "opt_out", "cancel_get"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var path string
			var jpegBytes []byte
			var stale store.NotificationClaim
			gets := 0
			photos, err := motionstore.OpenS3("https://store.invalid", "photos", "fixture", "secret", "", 1<<20, photoTransport(func(r *http.Request) (*http.Response, error) {
				if r.Body != nil {
					defer r.Body.Close()
				}
				if r.URL.Host != "store.invalid" || !strings.HasPrefix(r.URL.Path, "/photos/motion/7/") || r.Header.Get("Authorization") == "" {
					t.Error("invalid scoped request")
					return nil, errors.New("invalid request")
				}
				switch r.Method {
				case http.MethodPut:
					if path != "" {
						t.Error("duplicate PUT")
					}
					path = r.URL.Path
					data, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					jpegBytes = data
					return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
				case http.MethodGet:
					gets++
					if r.URL.Path != path || r.Context().Err() != nil {
						t.Error("unexpected GET")
					}
					if name == "cancel_get" && gets == 1 {
						cancel()
						if r.Context().Err() != context.Canceled {
							t.Error("delivery cancellation did not reach S3 GET")
						}
						return nil, errors.New("interrupted GET")
					}
					if stale.ID != 0 {
						// Try the old completion while the replacement is still sending,
						// not after its terminal state would independently reject the write.
						if ok, err := repo.CompleteNotificationJob(r.Context(), stale, time.Now().Unix()); err != nil || ok {
							t.Errorf("stale completion: ok=%v err=%v", ok, err)
						}
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(jpegBytes)), ContentLength: int64(len(jpegBytes))}, nil
				default:
					t.Errorf("unexpected S3 method %s", r.Method)
					return nil, errors.New("unexpected method")
				}
			}))
			if err != nil {
				t.Fatal(err)
			}
			write, err := S3PhotoWriter(repo, photos)
			if err != nil {
				t.Fatal(err)
			}
			out, err := write(work, 7, d, frame)
			if err != nil || out.JobID == 0 || path != "/photos/"+out.PhotoKey {
				t.Fatalf("write %+v: %v", out, err)
			}
			if _, err := jpeg.Decode(bytes.NewReader(jpegBytes)); err != nil {
				t.Fatal(err)
			}
			var caption string
			err = db.QueryRowContext(ctx, `SELECT j.message FROM motion_events e JOIN notification_jobs j ON j.photo_key=e.photo_key AND j.device_id=e.cam_id
 WHERE e.id=? AND e.cam_id=7 AND e.photo_key=? AND e.photo_state='ready' AND j.id=? AND j.state='pending' AND j.payload->>'$.user_ids'='[1]'`, out.EventID, out.PhotoKey, out.JobID).Scan(&caption)
			if err != nil || caption == "" {
				t.Fatalf("pending job: %v", err)
			}
			if name == "opt_out" {
				exec("UPDATE push_settings SET enabled=0 WHERE user_id=1 AND device_type='cams' AND device_id=7")
				defer exec("UPDATE push_settings SET enabled=1 WHERE user_id=1 AND device_type='cams' AND device_id=7")
			}
			capture := new(motionCapture)
			sender, err := notify.NewTelegramWorker(repo, photos, capture, "s3-test", 1)
			if err != nil {
				t.Fatal(err)
			}
			n, err := sender.DeliverBatch(ctx)
			wantState := "sent"
			if name == "cancel_get" {
				// Interrupted before any send: leave the claim for expiry, not completion.
				wantState = "sending"
				if n != 0 || !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled batch: %d, %v", n, err)
				}
			} else if n != 1 || err != nil {
				t.Fatalf("batch: %d, %v", n, err)
			}
			assertUpload := func() {
				t.Helper()
				if capture.calls != 1 || len(capture.uploads) != 1 || capture.uploads[0].caption != caption || !bytes.Equal(capture.uploads[0].photo, jpegBytes) {
					t.Fatal("expected exactly the persisted caption and S3 JPEG")
				}
			}
			if name == "deliver" {
				assertUpload()
			} else if capture.calls != 0 {
				t.Fatal("unexpected Telegram request")
			}
			if (name == "opt_out" && gets != 0) || (name != "opt_out" && gets != 1) {
				t.Fatalf("GET count: %d", gets)
			}
			var state string
			err = db.QueryRowContext(t.Context(), `SELECT state FROM notification_jobs WHERE id=? AND attempts=1 AND claimed_generation=1 AND claimed_by='s3-test'`, out.JobID).Scan(&state)
			if err != nil || state != wantState {
				t.Fatalf("job state=%q: %v", state, err)
			}
			if name != "cancel_get" {
				return
			}
			recovery, err := notify.NewTelegramWorker(repo, photos, capture, "s3-recovery", 1)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := recovery.DeliverBatch(t.Context()); err != nil || n != 0 || gets != 1 || capture.calls != 0 {
				t.Fatalf("premature reclaim: settled=%d gets=%d sends=%d err=%v", n, gets, capture.calls, err)
			}
			// Expire only this claim without sleeping or changing its owner/generation.
			stale = store.NotificationClaim{ID: out.JobID, NodeID: "s3-test", Generation: 1}
			if _, err := db.ExecContext(t.Context(), `UPDATE notification_jobs SET available_at=1 WHERE id=? AND state='sending' AND claimed_by=? AND claimed_generation=?`, stale.ID, stale.NodeID, stale.Generation); err != nil {
				t.Fatal(err)
			}
			if n, err := recovery.DeliverBatch(t.Context()); err != nil || n != 1 {
				t.Fatalf("recovery: settled=%d err=%v", n, err)
			}
			err = db.QueryRowContext(t.Context(), `SELECT state FROM notification_jobs WHERE id=? AND attempts=2 AND claimed_generation=2 AND claimed_by='s3-recovery'`, out.JobID).Scan(&state)
			if err != nil || state != "sent" {
				t.Fatalf("recovered job state=%q: %v", state, err)
			}
			for _, w := range []*notify.Worker{sender, recovery} {
				if n, err := w.DeliverBatch(t.Context()); err != nil || n != 0 {
					t.Fatalf("replayed batch: settled=%d err=%v", n, err)
				}
			}
			if gets != 2 {
				t.Fatalf("GET count after recovery: %d", gets)
			}
			assertUpload()
		})
	}
}
