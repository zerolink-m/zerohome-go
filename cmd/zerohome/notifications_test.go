package main

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/zerolink-m/zerohome-go/internal/notify"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// One claim, two recipients. Interrupting the second forces a final write
// for the first, which must finish before the service releases its pool.
type notificationProbe struct {
	lost     bool
	writing  chan struct{}
	release  chan struct{}
	writeErr error
	progress []int64
}

func (p *notificationProbe) ClaimNotificationJobs(_ context.Context, node string, _ int64, _ int, _ int64) ([]store.NotificationClaim, error) {
	return []store.NotificationClaim{{NodeID: node}}, nil
}
func (p *notificationProbe) RenewNotificationClaim(context.Context, store.NotificationClaim, int64, int64) (bool, error) {
	return true, nil
}
func (p *notificationProbe) CompleteNotificationJob(context.Context, store.NotificationClaim, int64) (bool, error) {
	panic("unexpected completion")
}
func (p *notificationProbe) FailNotificationJob(_ context.Context, _ store.NotificationClaim, _, _ int64, ids []int64) (bool, error) {
	close(p.writing)
	<-p.release
	p.progress = ids
	return p.writeErr == nil, p.writeErr
}
func (p *notificationProbe) Load(context.Context, store.NotificationClaim) (notify.Job, error) {
	return notify.Job{RecipientIDs: []int64{1, 2}}, nil
}
func (p *notificationProbe) Deliver(ctx context.Context, _ store.NotificationClaim, _ notify.Message, id int64) (bool, error) {
	if p.lost {
		return false, notify.ErrClaimLost
	}
	if id == 1 {
		return true, nil
	}
	<-ctx.Done()
	return false, ctx.Err()
}
func (p *notificationProbe) worker(*sql.DB) (*notify.Worker, error) {
	return notify.NewWorker(p, p, p, "offline", 1)
}

func TestNotificationShutdownJoinsProgress(t *testing.T) {
	for _, reason := range []string{"signal", "serve failure", "write failure"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				p := &notificationProbe{writing: make(chan struct{}), release: make(chan struct{})}
				if reason == "write failure" {
					p.writeErr = errors.New("private detail")
				}
				failed := make(chan struct{})
				serveErr := errors.New("serve failed")
				result := make(chan error, 1)
				go func() {
					result <- runReadyService(ctx, new(sql.DB), p.worker, func(ctx context.Context) error {
						select {
						case <-ctx.Done():
							return nil
						case <-failed:
							return serveErr
						}
					})
				}()
				synctest.Wait()
				if reason == "serve failure" {
					close(failed)
				} else {
					cancel()
				}
				<-p.writing
				synctest.Wait()
				if len(result) != 0 {
					t.Error("returned before progress write finished")
				}
				close(p.release)
				err := <-result
				if len(p.progress) != 1 || p.progress[0] != 1 {
					t.Fatalf("progress: %v", p.progress)
				}
				switch reason {
				case "signal":
					if err != nil {
						t.Fatal(err)
					}
				case "serve failure":
					if !errors.Is(err, serveErr) {
						t.Fatalf("serve error: %v", err)
					}
				case "write failure":
					if !errors.Is(err, notify.ErrRetry) {
						t.Fatalf("write error: %v", err)
					}
				}
			})
		})
	}
}

type offlineListener struct {
	closed chan struct{}
	once   sync.Once
}

func (l *offlineListener) Addr() net.Addr            { return &net.TCPAddr{} }
func (l *offlineListener) Accept() (net.Conn, error) { <-l.closed; return nil, net.ErrClosed }
func (l *offlineListener) Close() error              { l.once.Do(func() { close(l.closed) }); return nil }

func TestNotificationClaimLossShutsDownHTTP(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := &notificationProbe{lost: true}
		ln := &offlineListener{closed: make(chan struct{})}
		err := runReadyService(t.Context(), new(sql.DB), p.worker, func(ctx context.Context) error {
			return serveHTTP(ctx, new(http.Server), ln, nil, nil)
		})
		if !errors.Is(err, notify.ErrClaimLost) {
			t.Fatalf("worker error: %v", err)
		}
		select {
		case <-ln.closed:
		default:
			t.Fatal("HTTP listener still open")
		}
	})
}

func TestNotificationStartupGuards(t *testing.T) {
	factory := func(*sql.DB) (*notify.Worker, error) { t.Fatal("worker constructed before readiness"); return nil, nil }
	serve := func(context.Context) error { t.Fatal("unexpected serve"); return nil }
	if err := runReadyService(t.Context(), nil, factory, serve); err == nil {
		t.Fatal("accepted missing DB")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := runReadyService(ctx, new(sql.DB), factory, serve); err != nil {
		t.Fatal(err)
	}
	marker := errors.New("served without worker")
	if err := runReadyService(t.Context(), nil, nil, func(context.Context) error { return marker }); err != marker {
		t.Fatal(err)
	}
	for _, key := range []string{stagingCLIEnableEnv, stagingClusterEnableEnv, "ZEROHOME_MEDIA_WORKER"} {
		t.Run(key, func(t *testing.T) {
			if key == "ZEROHOME_MEDIA_WORKER" {
				t.Setenv(key, "isolated-v1")
				t.Setenv("ZEROHOME_MEDIA_CAMERA_ID", "42")
				t.Setenv("ZEROHOME_MYSQL_DSN", "test@unix(/nonexistent/mysql.sock)/test")
			} else {
				t.Setenv(key, "1")
			}
			if err := runWithNotifications(factory); err == nil || err.Error() != "notifications require ordinary mode" {
				t.Fatalf("mode guard: %v", err)
			}
		})
	}
}
