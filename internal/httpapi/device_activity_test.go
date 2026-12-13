package httpapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/onvif"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type activityCall struct {
	kind  string
	id    int64
	actor *store.Principal
	at    time.Time
}

type activityTestRecorder struct {
	t        *testing.T
	calls    []activityCall
	err      error
	onRecord func(context.Context)
}

func (r *activityTestRecorder) record(ctx context.Context, call activityCall) error {
	r.calls = append(r.calls, call)
	deadline, hasDeadline := ctx.Deadline()
	if ctx.Err() != nil || !hasDeadline || time.Until(deadline) > deviceActivityTimeout {
		r.t.Error("activity write did not get a fresh, bounded context")
	}
	if r.onRecord != nil {
		r.onRecord(ctx)
	}
	return r.err
}

func (r *activityTestRecorder) RecordCameraWatched(ctx context.Context, id int64, actor *store.Principal, at time.Time) error {
	return r.record(ctx, activityCall{"watched", id, actor, at})
}
func (r *activityTestRecorder) RecordCameraUsed(ctx context.Context, id int64, actor *store.Principal, at time.Time) error {
	return r.record(ctx, activityCall{"camera used", id, actor, at})
}
func (r *activityTestRecorder) RecordSwitchUsed(ctx context.Context, id int64, actor *store.Principal, at time.Time) error {
	return r.record(ctx, activityCall{"switch used", id, actor, at})
}

func (r *activityTestRecorder) assertCall(kind string, id int64, actor *store.Principal) {
	r.t.Helper()
	if len(r.calls) != 1 {
		r.t.Fatalf("got %d activity calls, want 1", len(r.calls))
	}
	call := r.calls[0]
	if call.kind != kind || call.id != id || !call.at.Equal(localHLSTestNow) ||
		(call.actor == nil) != (actor == nil) || actor != nil && *call.actor != *actor {
		r.t.Fatalf("unexpected activity call: %+v, want %s for %d with actor %+v", call, kind, id, actor)
	}
}

type activityStreamWriter struct {
	*cameraStreamRecorder
	failWrite, failFlush bool
}

func (w *activityStreamWriter) Write(b []byte) (int, error) {
	if w.failWrite && w.flushes == 1 {
		return len(b) - 1, nil
	}
	return w.ResponseRecorder.Write(b)
}

func (w *activityStreamWriter) FlushError() error {
	if w.failFlush && w.flushes == 1 {
		return io.ErrClosedPipe
	}
	w.Flush()
	return nil
}

func TestDeviceActivityCameraStream(t *testing.T) {
	init := []byte("\x00\x00\x00\x08ftyp")
	fragment := []byte("\x00\x00\x00\x08moof\x00\x00\x00\x09mdatx")
	for _, tc := range []struct {
		name                        string
		first                       []byte
		failWrite, failFlush, watch bool
	}{
		{name: "init only"},
		{name: "standalone moof", first: fragment[:8]},
		{name: "short write", first: fragment, failWrite: true},
		{name: "failed flush", first: fragment, failFlush: true},
		{name: "multiple fragments despite telemetry error", first: fragment, watch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 2, SessionID: 9, Role: "user"}
			base := &stubCameraStream{stubSessions: stubSessions{p: p}}
			s := newTestCameraStream(t, base, nil)
			s.now = func() time.Time { return localHLSTestNow }
			record := &activityTestRecorder{t: t, err: errors.New("synthetic telemetry error")}
			s.sessions = &struct {
				*stubCameraStream
				*activityTestRecorder
			}{base, record}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			hub := ingest.New(0, 0)
			gen := hub.Reset(nil)
			s.fixtureCameraStream = &fixtureCameraStream{id: 7, hub: hub, generation: gen, ctx: ctx, viewers: make(chan struct{}, 1)}
			if err := hub.FeedRemote(gen, init, tc.first); err != nil {
				t.Fatal(err)
			}
			w := &activityStreamWriter{cameraStreamRecorder: &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}, failWrite: tc.failWrite, failFlush: tc.failFlush}
			started, release := make(chan struct{}, 1), make(chan struct{})
			record.onRecord = func(ctx context.Context) {
				select {
				case started <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			w.onFlush = func() {
				switch {
				case tc.watch && w.flushes == 1:
					if err := hub.FeedRemote(gen, nil, fragment); err != nil {
						t.Fatal(err)
					}
				case tc.watch && w.flushes == 3:
					select {
					case <-started:
					case <-time.After(time.Second):
						t.Error("activity was not launched after first fragment")
					}
					cancel()
					close(release)
				case !tc.watch && (tc.first == nil || w.flushes == 2):
					cancel()
				}
			}
			r := httptest.NewRequest(http.MethodGet, testCameraStreamPath, nil).WithContext(ctx)
			r.Header.Set("Authorization", "Bearer example")
			if !testServeCameraStream(s, w, r) || w.Code != http.StatusOK {
				t.Fatalf("stream not served: %d", w.Code)
			}
			if tc.watch {
				record.assertCall("watched", 7, &p)
				if w.flushes != 3 || !bytes.Equal(w.Body.Bytes(), bytes.Join([][]byte{init, fragment, fragment}, nil)) {
					t.Fatal("telemetry interfered with subsequent media")
				}
			} else if len(record.calls) != 0 {
				t.Fatal("recorded an undelivered fragment or non-media box")
			}
		})
	}
}

func TestDeviceActivityFixtureControls(t *testing.T) {
	p := store.Principal{UserID: 5}
	for _, tc := range []struct {
		name, method                                  string
		share, revoked, providerFails, telemetryFails bool
		status                                        int
	}{
		{name: "read", method: http.MethodGet, status: 200},
		{name: "session command", method: http.MethodPost, status: 200},
		{name: "shared command with telemetry failure", method: http.MethodPost, share: true, telemetryFails: true, status: 200},
		{name: "rejected command", method: http.MethodPost, providerFails: true, status: 502},
		{name: "revoked share", method: http.MethodPost, share: true, revoked: true, status: 401},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var wantActor *store.Principal
			if !tc.share {
				wantActor = &p
			}
			var telemetryErr error
			if tc.telemetryFails {
				telemetryErr = errors.New(tuyaTestSecret)
			}
			var shareErr error
			if tc.revoked {
				shareErr = store.ErrShareNotFound
			}
			ptzActivity := &activityTestRecorder{t: t, err: telemetryErr}
			ptzRepo := &localHLSTestRepo{shareErr: shareErr}
			ptzServer := ptzFixtureTestServer(t, ptzRepo)
			ptzServer.sessions = &struct {
				*localHLSTestRepo
				*activityTestRecorder
			}{ptzRepo, ptzActivity}
			ptz := &ptzFixtureStub{profiles: []onvif.Profile{{Token: "fixture", PTZConfigurationToken: "config"}}}
			if tc.providerFails {
				ptz.moveErr = onvif.ErrUnavailable
			}
			ptzAuth, tuyaAuth := localHLSTestSession, localHLSTestSession
			if tc.share {
				ptzAuth = localHLSTestShare(t, "stream", 42, 1100)
				tuyaAuth = tuyaTestShare(t, tuyaTestScope, 1100)
			}
			ptzResp := ptzFixtureRequest(t, ptzServer, &ptzFixture{cameraID: 42, client: ptz, authorize: func(context.Context, store.Principal, int64) (bool, error) { return true, nil }}, tc.method, ptzFixturePath, ptzAuth, ptzFixtureMove)

			tuyaActivity := &activityTestRecorder{t: t, err: telemetryErr}
			tuyaRepo := &tuyaFixtureTestRepo{failure: shareErr}
			tuyaServer := tuyaTestServer(t, tuyaRepo)
			tuyaServer.sessions = &struct {
				*tuyaFixtureTestRepo
				*activityTestRecorder
			}{tuyaRepo, tuyaActivity}
			tuya := tuyaTestFixture(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1.0/token":
					io.WriteString(w, `{"success":true,"result":{"access_token":"synthetic-token"}}`)
				case tuyaFixtureStatus:
					io.WriteString(w, `{"success":true,"result":[{"code":"switch_1","value":false}]}`)
				case tuyaFixtureCommand:
					accepted := "true"
					if tc.providerFails {
						accepted = "false"
					}
					io.WriteString(w, `{"success":true,"result":`+accepted+`}`)
				default:
					t.Fatalf("unexpected fixture path %s", r.URL.Path)
				}
			}, func(context.Context, store.Principal, int64) error { return nil })
			tuyaResp := tuyaTestRequest(tuyaServer, tuya, tc.method, tuyaTestPath, tuyaAuth, tuyaTestOn)
			code := "000"
			if tc.providerFails {
				code = "363"
			} else if tc.revoked {
				code = "167"
			}
			checkSessionItemEnvelope(t, ptzResp, tc.status, code)
			checkSessionItemEnvelope(t, tuyaResp, tc.status, code)
			if tc.method == http.MethodPost && tc.status == http.StatusOK {
				ptzActivity.assertCall("camera used", 42, wantActor)
				tuyaActivity.assertCall("switch used", 42, wantActor)
			} else if len(ptzActivity.calls) != 0 || len(tuyaActivity.calls) != 0 {
				t.Fatal("recorded a read or a failed command")
			}
		})
	}
}
