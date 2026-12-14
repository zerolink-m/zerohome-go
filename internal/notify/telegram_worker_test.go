package notify

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type telegramRepo struct {
	queueStub
	telegramLookup
	load func(context.Context, store.NotificationClaim) (store.NotificationDeliveryJob, error)
}

func (r telegramRepo) LoadNotificationJob(ctx context.Context, c store.NotificationClaim) (store.NotificationDeliveryJob, error) {
	return r.load(ctx, c)
}

type scopedRead func(int64, string) ([]byte, error)

func (f scopedRead) GetScoped(id int64, key string) ([]byte, error) { return f(id, key) }

func TestTelegramWorkerRequiresDependencies(t *testing.T) {
	photos := scopedRead(func(int64, string) ([]byte, error) { panic("unexpected read") })
	transport := telegramRoundTrip(func(*http.Request) (*http.Response, error) { panic("unexpected send") })
	for _, tc := range []struct {
		repo      TelegramRepository
		photos    ScopedPhotoReader
		transport http.RoundTripper
	}{
		{nil, photos, transport}, {telegramRepo{}, nil, transport}, {telegramRepo{}, photos, nil},
		{telegramRepo{}, photos, (*http.Transport)(nil)}, {telegramRepo{}, scopedRead(nil), transport},
	} {
		if w, err := NewTelegramWorker(tc.repo, tc.photos, tc.transport, "node", 1); w != nil || err != ErrInvalidWorker {
			t.Fatal("accepted missing dependency")
		}
	}
}

func TestTelegramWorkerInterruptsS3Read(t *testing.T) {
	for _, tc := range []struct {
		name    string
		want    error
		elapsed time.Duration
	}{
		{"caller canceled", context.Canceled, time.Second},
		{"claim lost", ErrClaimLost, renewInterval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				claim := store.NotificationClaim{ID: 8, NodeID: "node", Generation: 3}
				var renewals, reads int
				// No lookup or settlement is valid after interruption; leave those stubs nil.
				repo := telegramRepo{queueStub: queueStub{
					claim: func(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error) {
						return []store.NotificationClaim{claim}, nil
					},
					renew: func(context.Context, store.NotificationClaim, int64, int64) (bool, error) {
						renewals++
						return renewals == 1, nil
					},
				}}
				repo.load = func(context.Context, store.NotificationClaim) (store.NotificationDeliveryJob, error) {
					return store.NotificationDeliveryJob{Kind: "motion", DeviceType: "cams", DeviceID: 5, PhotoKey: "motion/5/event.jpg", RecipientIDs: []int64{7}}, nil
				}
				photos, err := motionstore.OpenS3("https://store.invalid", "photos", "access", "secret", "", 1024, telegramRoundTrip(func(r *http.Request) (*http.Response, error) {
					reads++
					if tc.want == context.Canceled {
						time.AfterFunc(time.Second, cancel)
					}
					<-r.Context().Done()
					if r.Context().Err() != context.Canceled {
						t.Error("GET reached storage timeout instead of worker cancellation")
					}
					// Even a successful response racing cancellation must not trigger a send.
					return &http.Response{StatusCode: 200, ContentLength: 4, Body: io.NopCloser(strings.NewReader("jpeg"))}, nil
				}))
				if err != nil {
					t.Fatal(err)
				}
				w, err := NewTelegramWorker(repo, photos, telegramRoundTrip(func(*http.Request) (*http.Response, error) {
					t.Error("late Telegram send")
					return telegramReply(200, `{"ok":true}`), nil
				}), "node", 1)
				if err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				n, err := w.DeliverBatch(ctx)
				if n != 0 || !errors.Is(err, tc.want) || reads != 1 || time.Since(start) != tc.elapsed {
					t.Fatalf("handled=%d err=%v reads=%d elapsed=%v", n, err, reads, time.Since(start))
				}
			})
		})
	}
}

func TestTelegramWorkerBatch(t *testing.T) {
	const key = "motion/5/event.jpg"
	for _, tc := range []struct {
		name    string
		reads   int
		steps   []string
		wantErr error
	}{
		{"ready", 1, []string{"resolve", "sendPhoto"}, nil},
		{"inline", 0, []string{"resolve", "sendPhoto"}, nil},
		{"missing", 1, []string{"resolve", "sendMessage"}, nil},
		{"too large", 1, []string{"resolve", "sendMessage"}, nil},
		{"cross camera", 0, []string{"resolve", "sendMessage"}, nil},
		{"removed event", 1, []string{"resolve", "sendMessage"}, nil},
		{"revoked", 1, []string{"resolve"}, nil},
		{"fallback", 1, []string{"resolve", "sendPhoto", "resolve", "sendMessage"}, nil},
		{"provider failure", 1, []string{"resolve", "sendPhoto", "resolve", "sendMessage"}, ErrDelivery},
		{"storage failure", 1, nil, ErrLoad},
		{"upload pending", 0, nil, ErrLoad},
		{"wrong owner", 0, nil, ErrClaimLost},
		{"lost on load", 0, nil, ErrClaimLost},
		{"lost on resolve", 1, []string{"resolve"}, ErrClaimLost},
		{"canceled read", 1, nil, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			claim := store.NotificationClaim{ID: 8, NodeID: "node", Generation: 3}
			if tc.name == "wrong owner" {
				claim.NodeID = "other"
			}
			var claimed, completed, failed bool
			var reads int
			var steps []string
			check := func(c store.NotificationClaim) {
				if c != claim || c.NodeID != "node" {
					t.Error("incorrect claim fence")
				}
			}
			repo := telegramRepo{queueStub: queueStub{
				claim: func(_ context.Context, node string, _ int64, _ int, _ int64) ([]store.NotificationClaim, error) {
					if node != "node" {
						t.Error("wrong node")
					}
					if claimed {
						return nil, nil
					}
					claimed = true
					return []store.NotificationClaim{claim}, nil
				},
				renew: func(_ context.Context, c store.NotificationClaim, _, _ int64) (bool, error) {
					check(c)
					return true, nil
				},
				done: func(_ context.Context, c store.NotificationClaim, _ int64) (bool, error) {
					check(c)
					completed = true
					return true, nil
				},
				fail: func(_ context.Context, c store.NotificationClaim, _, max int64, sent []int64) (bool, error) {
					check(c)
					if max != 5 || len(sent) != 0 {
						t.Error("incorrect retry progress")
					}
					failed = true
					return true, nil
				},
			}}
			repo.load = func(_ context.Context, c store.NotificationClaim) (store.NotificationDeliveryJob, error) {
				check(c)
				job := store.NotificationDeliveryJob{Kind: "motion", DeviceType: "cams", DeviceID: 5, PhotoKey: key, Text: "fixture", RecipientIDs: []int64{6, 7}, DeliveredIDs: []int64{6}}
				switch tc.name {
				case "inline":
					job.Photo = []byte("inline")
				case "cross camera":
					job.PhotoKey = "motion/6/event.jpg"
				case "lost on load":
					return store.NotificationDeliveryJob{}, store.ErrNotificationClaimUnavailable
				case "upload pending":
					return store.NotificationDeliveryJob{}, store.ErrNotificationPhotoPending
				}
				return job, nil
			}
			repo.telegramLookup = func(_ context.Context, c store.NotificationClaim, id int64) (store.NotificationTelegramTarget, error) {
				check(c)
				if id != 7 || reads != tc.reads {
					t.Error("incorrect recipient or premature lookup")
				}
				steps = append(steps, "resolve")
				target := store.NotificationTelegramTarget{Kind: "motion", DeviceType: "cams", DeviceID: 5, PhotoKey: key, ChatID: 7, BotToken: "fixture"}
				if tc.name == "removed event" {
					target.PhotoKey = ""
				}
				if tc.name == "lost on resolve" {
					return store.NotificationTelegramTarget{}, store.ErrNotificationClaimUnavailable
				}
				if tc.name == "revoked" {
					return store.NotificationTelegramTarget{}, nil
				}
				return target, nil
			}
			photos := scopedRead(func(id int64, k string) ([]byte, error) {
				reads++
				if id != 5 || k != key {
					t.Error("incorrect camera scope")
				}
				switch tc.name {
				case "missing":
					return nil, nil
				case "too large":
					return nil, motionstore.ErrTooLarge
				case "storage failure":
					return nil, errors.New("private storage diagnostic")
				case "canceled read":
					cancel()
				}
				return []byte("stored"), nil
			})
			transport := telegramRoundTrip(func(r *http.Request) (*http.Response, error) {
				method := strings.TrimPrefix(r.URL.Path, "/botfixture/")
				steps = append(steps, method)
				if method == "sendPhoto" {
					body, err := io.ReadAll(r.Body)
					want := "stored"
					if tc.name == "inline" {
						want = "inline"
					}
					if err != nil || !strings.Contains(string(body), want) {
						t.Error("wrong attachment")
					}
				}
				if tc.name == "provider failure" || tc.name == "fallback" && method == "sendPhoto" {
					return nil, errors.New("private provider diagnostic")
				}
				return telegramReply(200, `{"ok":true}`), nil
			})
			w, err := NewTelegramWorker(repo, photos, transport, "node", 1)
			if err != nil || claimed {
				t.Fatal("construction failed or started work")
			}
			n, err := w.DeliverBatch(ctx)
			if !errors.Is(err, tc.wantErr) || err != nil && strings.Contains(err.Error(), "private") {
				t.Fatalf("unexpected result: %v", err)
			}
			wantRetry := tc.wantErr == ErrLoad || tc.wantErr == ErrDelivery
			if completed != (tc.wantErr == nil) || failed != wantRetry || (n == 1) != (completed || failed) || reads != tc.reads || !slices.Equal(steps, tc.steps) {
				t.Fatalf("handled=%d completed=%v failed=%v reads=%d steps=%v", n, completed, failed, reads, steps)
			}
		})
	}
}
