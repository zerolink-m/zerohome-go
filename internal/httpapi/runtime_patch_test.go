package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ runtimePatchRepository = store.Store{}

type stubGlobalPatch struct {
	stubGlobalRead
	patchErr       error
	patchCalls     int
	patchKey       string
	patchPrincipal store.Principal
	patchValue     json.RawMessage
	patchTime      time.Time
}

func (s *stubGlobalPatch) PatchGlobalSetting(_ context.Context, p store.Principal, key string, value json.RawMessage, now time.Time) (store.GlobalSetting, int64, error) {
	s.patchCalls++
	s.patchKey, s.patchPrincipal, s.patchValue, s.patchTime = key, p, value, now
	if s.patchErr != nil {
		return store.GlobalSetting{}, 0, s.patchErr
	}
	row, err := store.ProjectGlobalSetting(key, value)
	return row, 25, err
}

func TestGlobalSettingPatchWire(t *testing.T) {
	const motion = "MOTION_DETECTION_ENABLED"
	const valid = `{"data":{"global_setting":{"value":false}},"options":{"partial_allowed":false}}`
	const redactionMarker = "unsafe-marker"
	now := time.Unix(1_700_000_000, 0)
	admin := store.Principal{UserID: 8, Role: "admin"}
	for _, tc := range []struct {
		name, key, body, code string
		status, calls         int
		principal             store.Principal
		patchErr              error
	}{
		{"edited", motion, valid, "002", 200, 1, admin, nil},
		{"no bearer", motion, valid, "177", 401, 0, store.Principal{}, nil},
		{"no admin", motion, valid, "186", 403, 0, store.Principal{UserID: 8, Role: "user"}, nil},
		{"raw body", motion, `{"MOTION_DETECTION_ENABLED":false}`, "269", 422, 0, admin, nil},
		{"required value", motion, `{"data":{"global_setting":{}}}`, "269", 422, 0, admin, nil},
		{"strict no extra fields", motion, `{"data":{"global_setting":{"value":false,"unsafe-marker":"unsafe-marker"}}}`, "269", 422, 0, admin, nil},
		{"invalid value", motion, `{"data":{"global_setting":{"value":"unsafe-marker"}}}`, "269", 422, 1, admin, store.ErrInvalidGlobalSettingValue},
		{"read-only secret", "JWT_SECRET_SHARE", `{"data":{"global_setting":{"value":"unsafe-marker"}}}`, "269", 422, 1, admin, store.ErrGlobalSettingNotWritable},
		{"missing key", "DB_PASSWORD", valid, "215", 404, 1, admin, store.ErrGlobalSettingNotFound},
		{"db forbidden", motion, valid, "186", 403, 1, admin, store.ErrForbidden},
		{"db failure", motion, valid, "332", 500, 1, admin, errors.New(redactionMarker)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubGlobalPatch{stubGlobalRead: stubGlobalRead{stubSessions: stubSessions{p: tc.principal}}, patchErr: tc.patchErr}
			s, err := newServer("", func() time.Time { return now }, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPatch, "/v1/global_settings/"+tc.key, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			if tc.principal.UserID != 0 {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if repo.patchCalls != tc.calls || (tc.calls > 0 && (repo.patchPrincipal != admin || repo.patchKey != tc.key || !repo.patchTime.Equal(now))) || strings.Contains(w.Body.String(), redactionMarker) {
				t.Fatal("unexpected repository call or unsafe response")
			}
			if tc.status != http.StatusOK {
				assertSessionItemJSON(t, env["data"], `{}`)
				if cache := w.Header().Get("Cache-Control"); cache != "no-store, no-cache, must-revalidate, max-age=0" {
					t.Fatalf("expected default error cache policy, got %q", cache)
				}
				return
			}
			assertSessionItemJSON(t, env["data"], `{"global_setting":{"key":"MOTION_DETECTION_ENABLED","value":false}}`)
			meta := env["metadata"].(map[string]any)
			if meta["revision"] != float64(25) || meta["restart_required"] != true || w.Header().Get("Cache-Control") != "private, no-store" || string(repo.patchValue) != "false" {
				t.Fatal("unexpected mutation response or value")
			}
		})
	}
}

func TestGlobalSettingPatchBudgetIsSeparate(t *testing.T) {
	const path = "/v1/global_settings/MOTION_DETECTION_ENABLED"
	row, err := store.ProjectGlobalSetting("MOTION_DETECTION_ENABLED", []byte(`true`))
	if err != nil {
		t.Fatal(err)
	}
	repo := &stubGlobalPatch{stubGlobalRead: stubGlobalRead{stubSessions: stubSessions{p: store.Principal{UserID: 12, Role: "admin"}}, rows: []store.GlobalSetting{row}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(method string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(method, path, strings.NewReader(`{"data":{"global_setting":{"value":true}}}`))
		r.Header.Set("Authorization", "Bearer example")
		r.Header.Set("Content-Type", "application/json")
		s.ServeHTTP(w, r)
		return w
	}
	for i := 0; i < 30; i++ {
		checkSessionItemEnvelope(t, request(http.MethodPatch), 200, "002")
	}
	w := request(http.MethodPatch)
	checkSessionItemEnvelope(t, w, 429, "321")
	if got := w.Header().Get("Retry-After"); got != "3" {
		t.Fatalf("expected baseline Retry-After of 3, got %q", got)
	}
	checkSessionItemEnvelope(t, request(http.MethodGet), 200, "000")
	if repo.patchCalls != 30 || repo.calls != 1 {
		t.Fatal("expected isolated write budget")
	}
}
