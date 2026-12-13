package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ cameraPatchRepository = store.Store{}

type stubCameraPatches struct {
	stubCameraCreates
	patch      store.CameraPatch
	patchCalls int
	changed    bool
	badOwner   bool
	patchErr   error
}

func (s *stubCameraPatches) PatchCamera(_ context.Context, p store.Principal, id int64, patch store.CameraPatch, now time.Time) (store.CameraMetadata, bool, error) {
	s.patchCalls++
	s.patch = patch
	owner := p.UserID
	if s.badOwner || p.Role == "admin" {
		owner++
	}
	row := store.CameraMetadata{ID: id, Owner: owner, Name: "fixture", UpdatedAt: now.Unix(), CameraOwnerMetadata: &store.CameraOwnerMetadata{Password: "fixture-password"}}
	return row, s.changed, s.patchErr
}

func cameraPatchRequest(s *server, method, path, body, auth string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", auth)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestCameraPatchWire(t *testing.T) {
	const (
		base  = "/v1/cams"
		empty = `{"data":{"cam":{}}}`
		good  = `{"data":{"cam":{"name":"fixture","enabled":0,"notify":false,"record":0,"onvif_enabled":0.0,"onvif_snapshot_enabled":false,"onvif_ptz_enabled":-0}}}`
		bad   = `{"data":{"cam":{"name":"fixture","address":"never-return-me","path":"never-return-me","password":"never-return-me","control_password":"never-return-me","record_metadata":{"local":{"path":"never-return-me"}},"protocol":null,"owner":7}}}`
		flags = `{"data":{"cam":{"name":null,"enabled":1,"notify":true,"record":"0","onvif_enabled":null,"onvif_snapshot_enabled":0.1,"onvif_ptz_enabled":1e-500}}}`
	)
	name := "fixture"
	allOff := store.CameraPatch{Name: &name, Disable: true, DisableNotification: true, DisableRecording: true, DisableONVIF: true, DisableONVIFSnapshot: true, DisableONVIFPTZ: true}
	for _, tc := range []struct {
		name, path, body, code           string
		status                           int
		wantPatch                        *store.CameraPatch
		repoErr                          error
		changed, noAuth, admin, badOwner bool
		fields                           []string
	}{
		{name: "owner rename and explicit off flags", path: "/7", body: good, code: "002", status: 200, wantPatch: &allOff, changed: true},
		{name: "admin edits foreign camera", path: "/7", body: good, code: "002", status: 200, wantPatch: &allOff, changed: true, admin: true},
		{name: "empty patch", path: "/7", body: empty, code: "007", status: 200, wantPatch: &store.CameraPatch{}},
		{name: "guest denied", path: "/7", body: empty, code: "189", status: 403, wantPatch: &store.CameraPatch{}, repoErr: store.ErrCameraNotManageable},
		{name: "missing or invisible", path: "/7", body: empty, code: "215", status: 404, wantPatch: &store.CameraPatch{}, repoErr: store.ErrCameraNotFound},
		{name: "imported read only", path: "/7", body: empty, code: "399", status: 400, wantPatch: &store.CameraPatch{}, repoErr: store.ErrImportedCameraReadOnly, admin: true},
		{name: "recording permission denied", path: "/7", body: good, code: "386", status: 403, wantPatch: &allOff, repoErr: store.ErrCameraRecordingNotAllowed},
		{name: "missing authentication", path: "/7", body: good, code: "177", status: 401, noAuth: true},
		{name: "malformed id", path: "/nan", body: good, code: "269", status: 422},
		{name: "wrong envelope", path: "/7", body: `{"data":{"cams":[]}}`, code: "269", status: 422, fields: []string{"cam"}},
		{name: "unsupported fields with otherwise valid name", path: "/7", body: bad, code: "269", status: 422, fields: []string{"address", "path", "password", "control_password", "protocol", "record_metadata", "owner"}},
		{name: "non-off or null values", path: "/7", body: flags, code: "269", status: 422, fields: []string{"name", "enabled", "notify", "record", "onvif_enabled", "onvif_snapshot_enabled", "onvif_ptz_enabled"}},
		{name: "oversize Unicode name", path: "/7", body: `{"data":{"cam":{"name":"` + strings.Repeat("é", 256) + `"}}}`, code: "269", status: 422, fields: []string{"name"}},
		{name: "bulk remains unwired", path: "/bulk/7,8", body: good, code: "217", status: 404},
		{name: "unrelated path remains unwired", path: "/7/stream", body: good, code: "217", status: 404},
		{name: "database error is redacted", path: "/7", body: good, code: "332", status: 500, wantPatch: &allOff, repoErr: errors.New("never-return-me")},
		{name: "foreign owner projection withheld", path: "/7", body: good, code: "332", status: 500, wantPatch: &allOff, badOwner: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			if tc.admin {
				p.Role = "admin"
			}
			repo := &stubCameraPatches{changed: tc.changed, patchErr: tc.repoErr, badOwner: tc.badOwner}
			repo.p = p
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			auth := "Bearer example"
			if tc.noAuth {
				auth = ""
			}
			w := cameraPatchRequest(h, http.MethodPatch, base+tc.path, tc.body, auth)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.wantPatch != nil {
				if repo.patchCalls != 1 || !reflect.DeepEqual(repo.patch, *tc.wantPatch) {
					t.Fatalf("incorrect patch: calls=%d, patch=%#v", repo.patchCalls, repo.patch)
				}
			} else if repo.patchCalls != 0 {
				t.Fatal("rejected request reached the store")
			}
			if tc.status != http.StatusNotFound && w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatal("patch response may be cached")
			}
			if strings.Contains(w.Body.String(), "never-return-me") || (tc.status != 200 && strings.Contains(w.Body.String(), "fixture-password")) {
				t.Fatal("patch error leaked a sensitive value")
			}
			if tc.status == 200 {
				cam := env["data"].(map[string]any)["cam"].(map[string]any)
				if cam["name"] != name || cam["password"] != "fixture-password" {
					t.Fatal("missing owner projection")
				}
			}
			if len(tc.fields) > 0 {
				fields := env["error"].(map[string]any)["fields"].(map[string]any)
				for _, field := range tc.fields {
					if fields[field] == nil {
						t.Errorf("missing validation error for %s", field)
					}
				}
			}
		})
	}
}

func TestCameraPatchSharesCreateWriteLimit(t *testing.T) {
	const auth = "Bearer example"
	const patch = `{"data":{"cam":{}}}`
	const create = `{"data":{"cam":` + cameraCreateGood + `}}`
	now := time.Unix(1_700_000_000, 0)
	repo := &stubCameraPatches{}
	repo.p = store.Principal{UserID: 7, Role: "user"}
	h, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	redirect := cameraPatchRequest(h, http.MethodPatch, "/v1/cams/7/?partial_allowed=false", patch, auth)
	if redirect.Code != 307 || redirect.Header().Get("Cursed-Code") != "055" || redirect.Header().Get("Location") != "http://example.com/v1/cams/7?partial_allowed=false" {
		t.Fatalf("unexpected redirect: %d %v", redirect.Code, redirect.Header())
	}
	for range 10 {
		checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPost, "/v1/cams", create, auth), 201, "039")
		checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPatch, "/v1/cams/7", patch, auth), 200, "007")
	}
	checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPatch, "/v1/cams/7", patch, auth), 429, "321")
	checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPost, "/v1/cams", create, auth), 429, "321")
	if repo.calls != 10 || repo.patchCalls != 10 {
		t.Fatal("redirect or rate-limited request reached the repository")
	}
}
