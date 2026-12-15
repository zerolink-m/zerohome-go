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
var _ cameraBulkPatchRepository = store.Store{}

type stubCameraPatches struct {
	stubCameraCreates
	patch        store.CameraPatch
	patchCalls   int
	changed      bool
	badOwner     bool
	patchErr     error
	batch        []store.CameraPatchItem
	partial      bool
	batchResults []store.CameraPatchResult
}

func (s *stubCameraPatches) PatchCameras(_ context.Context, p store.Principal, items []store.CameraPatchItem, partial bool, now time.Time) ([]store.CameraPatchResult, error) {
	s.patchCalls++
	s.batch, s.partial = items, partial
	if p.UserID != s.p.UserID || p.Role != s.p.Role || now.IsZero() {
		return nil, errors.New("missing principal or timestamp")
	}
	return s.batchResults, s.patchErr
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
		bad   = `{"data":{"cam":{"name":"fixture","address":"never-return-me","path":"never-return-me","password":"never-return-me\n","control_password":"never-return-me","record_metadata":{"local":{"path":"never-return-me"}},"protocol":null,"owner":7}}}`
		flags = `{"data":{"cam":{"name":null,"enabled":1,"notify":true,"record":"0","onvif_enabled":null,"onvif_snapshot_enabled":0.1,"onvif_ptz_enabled":1e-500}}}`
	)
	name := "fixture"
	address, port, path, user, pass := "192.0.2.1", int64(8554), "/live?channel=1", "camera", "never-return-me"
	source := store.CameraPatch{Address: &address, Port: &port, Path: &path, Username: &user, Password: &pass}
	const edit = `{"data":{"cam":{"address":"192.0.2.1","port":8554,"path":"/live?channel=1","username":"camera","password":"never-return-me"}}}`
	allOff := store.CameraPatch{Name: &name, Disable: true, DisableNotification: true, DisableRecording: true, DisableONVIF: true, DisableONVIFSnapshot: true, DisableONVIFPTZ: true}
	for _, tc := range []struct {
		name, path, body, code           string
		status                           int
		wantPatch                        *store.CameraPatch
		repoErr                          error
		changed, noAuth, admin, badOwner bool
		fields                           []string
	}{
		{name: "source fields", path: "/7", body: edit, code: "002", status: 200, wantPatch: &source, changed: true},
		{name: "source lock refused", path: "/7", body: edit, code: "269", status: 422, wantPatch: &source, repoErr: store.ErrInvalidCameraPatch},
		{name: "source session changed", path: "/7", body: edit, code: "167", status: 401, wantPatch: &source, repoErr: store.ErrTokenInvalid},
		{name: "invalid source values", path: "/7", body: `{"data":{"cam":{"address":"rtsp://never-return-me@192.0.2.1","path":"//never-return-me","port":1.2,"username":null,"password":{"v":"never-return-me"}}}}`, status: 422, code: "269", fields: []string{"address", "port", "path", "username", "password"}},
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
		{name: "bulk requires plural envelope", path: "/bulk/7,8", body: good, code: "269", status: 422, fields: []string{"cams"}},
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

func TestCameraPatchBulkWire(t *testing.T) {
	const one = `{"data":{"cams":[{}]}}`
	const two = `{"data":{"cams":[{"name":"new"},{"notify":false}]}}`
	row := func(id, owner int64) store.CameraPatchResult {
		return store.CameraPatchResult{ID: id, Camera: store.CameraMetadata{ID: id, Owner: owner, CameraOwnerMetadata: &store.CameraOwnerMetadata{Password: "fixture-password"}}}
	}
	missing := store.CameraPatchResult{ID: 8, Err: store.ErrCameraNotFound}
	foreign := row(8, 9)
	badID := row(8, 7)
	badID.Camera.ID = 9
	name := "new"
	pair := []store.CameraPatchItem{{ID: 8, Patch: store.CameraPatch{Name: &name}}, {ID: 4, Patch: store.CameraPatch{DisableNotification: true}}}
	single := []store.CameraPatchItem{{ID: 8}}
	for _, tc := range []struct {
		name, path, body, code string
		status                 int
		partial, admin, noAuth bool
		items                  []store.CameraPatchItem
		results                []store.CameraPatchResult
		err                    error
		success, failed        []float64
	}{
		{name: "deduplicated IDs, unchanged still edited", path: "8,08,4", body: two, code: "002", status: 200, items: pair, results: []store.CameraPatchResult{row(8, 7), row(4, 7)}, success: []float64{8, 4}},
		{name: "admin", admin: true, path: "8", body: one, code: "002", status: 200, items: single, results: []store.CameraPatchResult{foreign}, success: []float64{8}},
		{name: "atomic missing", path: "8,4", body: two, code: "215", status: 404, items: pair, err: store.ErrCameraNotFound},
		{name: "atomic imported", path: "8", body: one, code: "399", status: 400, items: single, err: store.ErrImportedCameraReadOnly},
		{name: "atomic guest", path: "8", body: one, code: "189", status: 403, items: single, err: store.ErrCameraNotManageable},
		{name: "missing auth", path: "8", body: one, code: "177", status: 401, noAuth: true},
		{name: "bad ID", path: "8,x", body: two, code: "269", status: 422},
		{name: "length mismatch", path: "8,8", body: two, code: "269", status: 422},
		{name: "empty", path: "8", body: `{"data":{"cams":[]}}`, code: "073", status: 400},
		{name: "too many", path: "8", body: `{"data":{"cams":[` + strings.Repeat(`{},`, 100) + `{}]}}`, code: "132", status: 400},
		{name: "atomic invalid", path: "8,4", body: `{"data":{"cams":[{},{"password":"never-return-me\n"}]}}`, code: "269", status: 422},
		{name: "body false overrides query", path: "8,4?partial_allowed=true", body: `{"data":{"cams":[{},{"enabled":1}]},"options":{"partial_allowed":false}}`, code: "269", status: 422},
		{name: "body true and mixed failures", path: "8,6,4?partial_allowed=false", body: `{"data":{"cams":[{"name":"new"},{"address":"never-return-me"},{"notify":false}]},"options":{"partial_allowed":true}}`, partial: true, code: "004", status: 200, items: pair, results: []store.CameraPatchResult{missing, row(4, 7)}, success: []float64{4}, failed: []float64{8, 6}},
		{name: "all failed first cause", path: "8,4?partial_allowed=yes", body: two, partial: true, code: "215", status: 404, items: pair, results: []store.CameraPatchResult{missing, {ID: 4, Err: store.ErrCameraNotManageable}}, failed: []float64{8, 4}},
		{name: "all invalid", path: "8,4?partial_allowed=1", body: `{"data":{"cams":[null,{"name":null}]}}`, code: "269", status: 422, failed: []float64{8, 4}},
		{name: "foreign projection", path: "8", body: one, code: "332", status: 500, items: single, results: []store.CameraPatchResult{foreign}},
		{name: "wrong projected ID", path: "8", body: one, code: "332", status: 500, items: single, results: []store.CameraPatchResult{badID}},
		{name: "short results", path: "8", body: one, code: "332", status: 500, items: single},
		{name: "reordered results", path: "8,4", body: two, code: "332", status: 500, items: pair, results: []store.CameraPatchResult{row(4, 7), row(8, 7)}},
		{name: "partial DB failure", path: "8?partial_allowed=on", body: one, partial: true, code: "332", status: 500, items: single, err: errors.New("never-return-me")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubCameraPatches{batchResults: tc.results, patchErr: tc.err}
			repo.p = store.Principal{UserID: 7, Role: "user"}
			if tc.admin {
				repo.p.Role = "admin"
			}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			auth := "Bearer example"
			if tc.noAuth {
				auth = ""
			}
			w := cameraPatchRequest(h, http.MethodPatch, "/v1/cams/bulk/"+tc.path, tc.body, auth)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if repo.partial != tc.partial || !reflect.DeepEqual(repo.batch, tc.items) || (tc.items == nil && repo.patchCalls != 0) || (tc.items != nil && repo.patchCalls != 1) {
				t.Fatalf("unexpected dispatch: calls=%d partial=%v items=%v", repo.patchCalls, repo.partial, repo.batch)
			}
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "never-return-me") || (tc.status != 200 && strings.Contains(w.Body.String(), "fixture-password")) {
				t.Fatal("cache or redaction failure")
			}
			if tc.failed == nil && tc.success == nil {
				return
			}
			cams := env["data"].(object)["cams"]
			check := func(items any, want []float64) {
				t.Helper()
				arr := items.([]any)
				if len(arr) != len(want) {
					t.Fatal("incorrect result length")
				}
				for i, id := range want {
					if arr[i].(object)["id"] != id {
						t.Fatal("wrong camera order")
					}
				}
			}
			if tc.failed != nil {
				obj := cams.(object)
				check(obj["failed"], tc.failed)
				cams = obj["succeeded"]
			}
			check(cams, tc.success)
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
	bulkRedirect := cameraPatchRequest(h, http.MethodPatch, "/v1/cams/bulk/7,8/?partial_allowed=true", patch, auth)
	if bulkRedirect.Code != 307 || bulkRedirect.Header().Get("Location") != "http://example.com/v1/cams/bulk/7,8?partial_allowed=true" {
		t.Fatal("bad bulk redirect")
	}
	for range 10 {
		checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPost, "/v1/cams", create, auth), 201, "039")
		checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPatch, "/v1/cams/7", patch, auth), 200, "007")
	}
	checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPatch, "/v1/cams/7", patch, auth), 429, "321")
	checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPatch, "/v1/cams/bulk/7", `{"data":{"cams":[{}]}}`, auth), 429, "321")
	checkSessionItemEnvelope(t, cameraPatchRequest(h, http.MethodPost, "/v1/cams", create, auth), 429, "321")
	if repo.calls != 10 || repo.patchCalls != 10 {
		t.Fatal("redirect or rate-limited request reached the repository")
	}
}
