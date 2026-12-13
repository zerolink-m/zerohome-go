package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubPushSettings struct {
	stubSessions
	err     error
	changed bool
	pushed  store.Principal
	device  string
	id      int64
	patch   store.PushSettingsPatch
}

func (s *stubPushSettings) GetOrPatchPushSettings(_ context.Context, p store.Principal, device string, id int64, patch store.PushSettingsPatch, _ time.Time) (store.PushSettings, bool, error) {
	s.pushed, s.device, s.id, s.patch = p, device, id, patch
	return store.PushSettings{ID: 1, UserID: p.UserID, DeviceType: device, DeviceID: id, Enabled: 1}, s.changed, s.err
}

func TestPushSettingsHTTP(t *testing.T) {
	const cams = "/v1/cams/3/push_settings"
	const switches = "/v1/switches/3/push_settings"
	const patch = `{"data":{"push_settings":{"enabled":false,"motion_min_confidence":"0.5","notify_state_change":"1"}}}`
	const emptyPatch = `{"data":{"push_settings":{}}}`
	const auth = "Bearer access-credential"
	for _, tc := range []struct {
		name, method, url, auth, body, code string
		status                              int
		patch                               store.PushSettingsPatch
		storeErr, authErr                   error
		called, changed                     bool
	}{
		{"camera get", "GET", cams, auth, "", "000", 200, nil, nil, nil, true, false},
		{"switch get", "GET", switches, auth, "", "000", 200, nil, nil, nil, true, false},
		{"switch patch with coercion", "PATCH", switches, auth, patch, "002", 200, store.PushSettingsPatch{"enabled": 0, "motion_min_confidence": 0.5, "notify_state_change": 1}, nil, nil, true, true},
		{"camera empty patch", "PATCH", cams, auth, emptyPatch, "007", 200, store.PushSettingsPatch{}, nil, nil, true, false},
		{"missing device", "GET", cams, auth, "", "215", 404, nil, store.ErrPushDeviceNotFound, nil, true, false},
		{"denied device", "PATCH", switches, auth, emptyPatch, "189", 403, store.PushSettingsPatch{}, store.ErrForbidden, nil, true, false},
		{"database error sanitized", "GET", cams, auth, "", "332", 500, nil, errors.New("test-secret"), nil, true, false},
		{"not a numeric ID", "GET", "/v1/cams/test-secret/push_settings", auth, "", "269", 422, nil, nil, nil, false, false},
		{"query token rejected", "GET", cams + "?token=access-credential", "", "", "177", 401, nil, nil, nil, false, false},
		{"auth required for patch", "PATCH", switches, "", emptyPatch, "177", 401, nil, nil, nil, false, false},
		{"auth rejected", "GET", switches, auth, "", "167", 401, nil, nil, store.ErrTokenInvalid, false, false},
		{"missing body key", "PATCH", cams, auth, `{"data":{}}`, "269", 422, nil, nil, nil, false, false},
		{"null not permitted", "PATCH", cams, auth, `{"data":{"push_settings":{"motion_detect_dog":null}}}`, "269", 422, nil, nil, nil, false, false},
		{"no extra fields or secret reflection", "PATCH", cams, auth, `{"data":{"push_settings":{"test-secret":"test-secret","notify_online":"test-secret"}}}`, "269", 422, nil, nil, nil, false, false},
		{"bad partial option is redacted", "PATCH", cams + "?partial_allowed=test-secret", auth, emptyPatch, "066", 400, nil, nil, nil, false, false},
		{"flag range", "PATCH", cams, auth, `{"data":{"push_settings":{"enabled":2}}}`, "269", 422, nil, nil, nil, false, false},
		{"threshold range", "PATCH", cams, auth, `{"data":{"push_settings":{"motion_min_object_size":-0.1}}}`, "269", 422, nil, nil, nil, false, false},
		{"no other route", "GET", "/v1/cams/3/push_settings/other", auth, "", "217", 404, nil, nil, nil, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			principal := store.Principal{UserID: 5, Role: "user"}
			repo := &stubPushSettings{stubSessions: stubSessions{p: principal, authErr: tc.authErr}, err: tc.storeErr, changed: tc.changed}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, tc.url, strings.NewReader(tc.body))
			r.Header.Set("Authorization", tc.auth)
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			var body struct {
				Code string `json:"code"`
				Data struct {
					Settings store.PushSettings `json:"push_settings"`
				} `json:"data"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body.Code != tc.code || (repo.device != "") != tc.called || !reflect.DeepEqual(repo.patch, tc.patch) {
				t.Fatalf("got %d %s (called=%v patch=%v)", w.Code, w.Body, repo.device != "", repo.patch)
			}
			if strings.Contains(w.Body.String(), "test-secret") || strings.Contains(w.Body.String(), "access-credential") {
				t.Fatalf("credential reflected: %s", w.Body)
			}
			if tc.called {
				device := strings.Split(tc.url, "/")[2]
				if repo.pushed != principal || repo.device != device || repo.id != 3 || w.Header().Get("Cache-Control") != "no-store, no-cache, must-revalidate, max-age=0" || w.Header().Get("Pragma") != "no-cache" || w.Header().Get("Expires") != "0" {
					t.Fatalf("incorrect request passed to store or caching policy: %+v, headers: %v", repo, w.Header())
				}
				if tc.status == 200 && (body.Data.Settings.UserID != principal.UserID || body.Data.Settings.DeviceType != device || body.Data.Settings.DeviceID != repo.id) {
					t.Fatalf("missing settings projection: %s", w.Body)
				}
			}
		})
	}
}

func TestPushSettingsSharedMethodLimits(t *testing.T) {
	now := time.Unix(100_000, 0)
	repo := &stubPushSettings{stubSessions: stubSessions{p: store.Principal{UserID: 1, Role: "user"}}}
	h, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, method := range []struct {
		name, body, header string
		capacity           int
	}{
		{"PATCH", `{"data":{"push_settings":{}}}`, "20", 20},
		{"GET", "", "60", 60},
	} {
		for i := 0; i <= method.capacity; i++ {
			path := "/v1/cams/3/push_settings"
			if i%2 == 0 {
				path = "/v1/switches/3/push_settings"
			}
			r := httptest.NewRequest(method.name, path, strings.NewReader(method.body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Authorization", "Bearer access-credential")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if i < method.capacity && w.Code != 200 {
				t.Fatalf("%s request %d: unexpected %d %s", method.name, i, w.Code, w.Body)
			}
			if i == method.capacity && (w.Code != 429 || !strings.Contains(w.Body.String(), `"321"`) || w.Header().Get("Cursed-Rate-Limit-Limit") != method.header) {
				t.Fatalf("%s limit missing: %d %v %s", method.name, w.Code, w.Header(), w.Body)
			}
		}
	}
}
