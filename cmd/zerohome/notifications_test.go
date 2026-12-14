package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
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
func (p *notificationProbe) worker(context.Context, *sql.DB, notify.ScopedPhotoReader) (*notify.Worker, error) {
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
					result <- runReadyService(ctx, new(sql.DB), nil, p.worker, func(ctx context.Context) error {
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
		err := runReadyService(t.Context(), new(sql.DB), nil, p.worker, func(ctx context.Context) error {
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
	factory := func(context.Context, *sql.DB, notify.ScopedPhotoReader) (*notify.Worker, error) {
		t.Fatal("worker constructed before readiness")
		return nil, nil
	}
	serve := func(context.Context) error { t.Fatal("unexpected serve"); return nil }
	if err := runReadyService(t.Context(), nil, nil, factory, serve); err == nil {
		t.Fatal("accepted missing DB")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := runReadyService(ctx, new(sql.DB), nil, factory, serve); err != nil {
		t.Fatal(err)
	}
	marker := errors.New("served without worker")
	if err := runReadyService(t.Context(), nil, nil, nil, func(context.Context) error { return marker }); err != marker {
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
			if err := runWithNotifications(factory, new(queueReadiness)); err == nil || err.Error() != "notifications require ordinary mode" {
				t.Fatalf("mode guard: %v", err)
			}
		})
	}
}

func TestTelegramOptIn(t *testing.T) {
	for _, env := range [][]string{nil, {telegramEnv + "=0"}, {"ZEROHOME_MYSQL_DSN=fixture", motionRootEnv + "=/fixture"}} {
		if enabled, err := telegramRequested(env); enabled || err != nil {
			t.Fatal("default enabled")
		}
	}
	opt := telegramEnv + "=standalone-v1"
	if enabled, err := telegramRequested([]string{opt}); !enabled || err != nil {
		t.Fatal("standalone rejected")
	}
	if enabled, err := telegramRequested([]string{telegramEnv + "=private-marker"}); enabled || err == nil || strings.Contains(err.Error(), "private-marker") {
		t.Fatal("invalid opt-in")
	}
	t.Setenv(telegramEnv, "standalone-v1")
	t.Setenv("ZEROHOME_MYSQL_DSN", "")
	if err := run(); err == nil || !strings.Contains(err.Error(), "ZEROHOME_MYSQL_DSN") {
		t.Fatalf("missing DB: %v", err)
	}
	for _, k := range []string{stagingCLIEnableEnv, stagingClusterEnableEnv, stagingClusterNodeEnv, "ZEROHOME_MEDIA_WORKER", "ZEROHOME_CLUSTER_ENABLED", "ZEROHOME_NODE_ID", motionEventDeleteEnv, "ZEROHOME_TELEGRAM_API_BASE"} {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, "1")
			if err := run(); err == nil || !strings.Contains(err.Error(), "standalone") {
				t.Fatalf("mode guard: %v", err)
			}
		})
	}
}

func TestTelegramTransport(t *testing.T) {
	tr := telegramTransport()
	defer tr.CloseIdleConnections()
	if tr.Proxy != nil || tr.TLSClientConfig.InsecureSkipVerify || tr.TLSClientConfig.MinVersion < tls.VersionTLS12 || tr.TLSClientConfig.ServerName != "api.telegram.org" || tr.DialContext == nil || tr.TLSHandshakeTimeout <= 0 || tr.ResponseHeaderTimeout <= 0 || tr.MaxResponseHeaderBytes <= 0 {
		t.Fatal("unsafe transport")
	}
	calls := 0
	post := telegramPOST{motionRoundTrip(func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("private-marker") })}
	for _, url := range []string{"http://api.telegram.org/", "https://else.invalid/", "https://api.telegram.org:443/", "https://user@api.telegram.org/", "https://api.telegram.org/?private-marker", "https://api.telegram.org/botfixture/sendMessage"} {
		req, err := http.NewRequest(http.MethodPost, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := post.RoundTrip(req); err != notify.ErrDelivery {
			t.Fatal("unexpected diagnostic")
		}
	}
	if calls != 1 {
		t.Fatal("wrong origin reached transport")
	}
}

type telegramProbe struct {
	*notificationProbe
	enabled bool
}

func (p *telegramProbe) StandaloneNotificationsEnabled(context.Context) bool { return p.enabled }
func (p *telegramProbe) LoadNotificationJob(context.Context, store.NotificationClaim) (store.NotificationDeliveryJob, error) {
	return store.NotificationDeliveryJob{Kind: "motion", DeviceType: "cams", DeviceID: 5, PhotoKey: "motion/5/event.jpg", RecipientIDs: []int64{1, 2}}, nil
}
func (p *telegramProbe) ResolveNotificationTelegram(_ context.Context, _ store.NotificationClaim, id int64) (store.NotificationTelegramTarget, error) {
	return store.NotificationTelegramTarget{Kind: "motion", DeviceType: "cams", DeviceID: 5, PhotoKey: "motion/5/event.jpg", ChatID: id, BotToken: "fixture"}, nil
}
func (p *telegramProbe) GetScoped(id int64, key string) ([]byte, error) {
	if id != 5 || key != "motion/5/event.jpg" {
		panic("unscoped photo")
	}
	return []byte("fixture-photo"), nil
}

func TestStandaloneTelegramShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := &telegramProbe{notificationProbe: &notificationProbe{writing: make(chan struct{}), release: make(chan struct{})}}
		calls := 0
		capture := motionRoundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil || !strings.Contains(string(body), "fixture-photo") || r.URL.String() != "https://api.telegram.org/botfixture/sendPhoto" {
				t.Error("unexpected request")
			}
			if calls == 1 {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true}`))}, nil
			}
			<-r.Context().Done()
			return nil, errors.New("private-marker")
		})
		if _, err := standaloneTelegram(ctx, p, p, capture); err != notify.ErrInvalidWorker {
			t.Fatal("accepted ambiguous mode")
		}
		q := standaloneQueue{p}
		if _, err := q.ClaimNotificationJobs(ctx, "test", 1, 1, 1); err != notify.ErrClaim {
			t.Fatal("unguarded claim")
		}
		if _, err := q.ResolveNotificationTelegram(ctx, store.NotificationClaim{}, 1); err != store.ErrNotificationClaimUnavailable {
			t.Fatal("unguarded send")
		}
		p.enabled = true
		if _, err := standaloneTelegram(ctx, p, nil, capture); err != notify.ErrInvalidWorker {
			t.Fatal("missing photos accepted")
		}
		poll := new(queueReadiness)
		result := make(chan error, 1)
		go func() {
			result <- runReadyService(ctx, new(sql.DB), p, func(ctx context.Context, _ *sql.DB, photos notify.ScopedPhotoReader) (*notify.Worker, error) {
				return standaloneTelegram(ctx, observedQueue{p, poll}, photos, capture)
			}, func(ctx context.Context) error { <-ctx.Done(); return nil })
		}()
		synctest.Wait()
		if !poll.polled.Load() {
			t.Error("successful claim did not unblock readiness")
		}
		cancel()
		<-p.writing
		synctest.Wait()
		if len(result) != 0 || calls != 2 {
			t.Error("unexpected shutdown or capture count")
		}
		close(p.release)
		if err := <-result; err != nil || len(p.progress) != 1 || p.progress[0] != 1 {
			t.Fatal("worker failed to drain")
		}
	})
}
