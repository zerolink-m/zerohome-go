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
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type photoTransport func(*http.Request) (*http.Response, error)

func (f photoTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestS3PhotoWriterMySQL(t *testing.T) {
	db, exec := privateMotionMySQL(t)
	repo := store.Store{DB: db}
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
	defer func() { stop(); <-done }()
	frame := motion.Frame{Width: 640, Height: 360, Pixels: make([]byte, 640*360*3)}
	for i := 2; i < len(frame.Pixels); i += 3 {
		frame.Pixels[i] = 255
	}
	d := store.MotionDetection{DetectedAt: 1, ObjectType: "person", Confidence: .9, ObjectSize: .2, Width: 200, Height: 200}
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
