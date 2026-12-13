package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ cameraCreateRepository = store.Store{}

type stubCameraCreates struct {
	stubSessions
	batch []store.NewCamera
	calls int
	err   error
}

func (s *stubCameraCreates) CreateCameras(_ context.Context, p store.Principal, inputs []store.NewCamera, now time.Time) ([]store.CameraMetadata, error) {
	s.calls++
	s.batch = inputs
	if s.err != nil {
		return nil, s.err
	}
	rows := make([]store.CameraMetadata, 0, len(inputs))
	for i, input := range inputs {
		rows = append(rows, store.CameraMetadata{
			ID: int64(i + 10), Owner: p.UserID, Name: input.Name, Protocol: &input.Protocol, Address: &input.Address,
			Port: input.Port, Path: input.Path, Enabled: input.Enabled, ControlProtocol: input.ControlProtocol,
			AddedAt: now.Unix(), UpdatedAt: now.Unix(),
			CameraOwnerMetadata: &store.CameraOwnerMetadata{
				Username: input.Username, Password: input.Password, Notify: input.Notify, ControlPassword: input.ControlPassword,
			},
		})
	}
	return rows, nil
}

const cameraCreateGood = `{"name":"first","protocol":"rtsp","address":"192.0.2.1","port":"554","username":" camera ","password":" fixture-stream ","enabled":1,"notify":null,"path":null,"control_protocol":"onvif","control_port":80.0,"control_password":"fixture-control"}`

func TestCameraCreateWire(t *testing.T) {
	const (
		single = `{"data":{"cam":` + cameraCreateGood + `}}`
		bad    = `{"protocol":"ufanet-smart-home","address":false,"port":65536,"username":"","password":"","control_password":{"value":"never-return-me"},"owner":99}`
		bulk   = `{"data":{"cams":[` + cameraCreateGood + `,` + bad + `,` + `"never-return-me"` + `,` + cameraCreateGood + `]}}`
	)
	for _, tc := range []struct {
		name, path, body, code     string
		status, accepted           int
		noAuth, dbFailure, notJSON bool
	}{
		{name: "single", body: single, status: 201, code: "039", accepted: 1},
		{name: "auth required", body: single, status: 401, code: "177", noAuth: true},
		{name: "empty body", status: 400, code: "073"},
		{name: "malformed JSON", body: "{", status: 400, code: "063"},
		{name: "unsupported format", body: single, notJSON: true, status: 415, code: "264"},
		{name: "single invalid", body: `{"data":{"cam":` + bad + `}}`, status: 422, code: "269"},
		{name: "invalid options", path: "?partial_allowed=maybe", body: single, status: 400, code: "066"},
		{name: "full bulk", path: "/bulk", body: `{"data":{"cams":[` + cameraCreateGood + `]}}`, status: 201, code: "039", accepted: 1},
		{name: "atomic validation", path: "/bulk?partial_allowed=on", body: strings.TrimSuffix(bulk, "}") + `,"options":{"partial_allowed":false}}`, status: 422, code: "269"},
		{name: "partial validation", path: "/bulk?partial_allowed=false", body: strings.TrimSuffix(bulk, "}") + `,"options":{"partial_allowed":true}}`, status: 201, code: "041", accepted: 2},
		{name: "all invalid", path: "/bulk?partial_allowed=yes", body: `{"data":{"cams":["never-return-me"]}}`, status: 422, code: "269"},
		{name: "no items", path: "/bulk", body: `{"data":{"cams":[]}}`, status: 400, code: "073"},
		{name: "bulk too large", path: "/bulk", body: `{"data":{"cams":[` + strings.Repeat(`{},`, 100) + `{}]}}`, status: 400, code: "132"},
		{name: "database failure", path: "/bulk?partial_allowed=true", body: bulk, status: 500, code: "332", accepted: 2, dbFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubCameraCreates{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
			if tc.dbFailure {
				repo.err = errors.New("database error contains never-return-me")
			}
			now := time.Unix(1_700_000_000, 0)
			h, err := newServer("", func() time.Time { return now }, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/v1/cams"+tc.path, strings.NewReader(tc.body))
			if tc.notJSON {
				r.Header.Set("Content-Type", "text/plain")
			} else {
				r.Header.Set("Content-Type", "application/json; charset=utf-8")
			}
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if len(repo.batch) != tc.accepted || (repo.calls == 1) != (tc.accepted > 0) {
				t.Fatal("unexpected number of staged inputs or repository calls")
			}
			if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "never-return-me") {
				t.Fatal("camera response may leak credentials")
			}
			data := env["data"].(map[string]any)
			switch tc.name {
			case "single":
				cam := data["cam"].(map[string]any)
				input := repo.batch[0]
				if cam["owner"] != float64(7) || cam["id"] != float64(10) || cam["added_at"] != float64(now.Unix()) ||
					cam["password"] != " fixture-stream " || cam["control_password"] != "fixture-control" ||
					input.Notify != 0 || input.Enabled != 1 || input.Port != 554 || *input.ControlPort != 80 || input.Path != "" {
					t.Fatal("incorrect camera defaults, ownership, or explicit fields")
				}
			case "single invalid":
				fields := env["error"].(map[string]any)["fields"].(map[string]any)
				for _, field := range []string{"protocol", "address", "port", "username", "password", "control_password", "owner"} {
					if fields[field] == nil {
						t.Errorf("missing validation field %q", field)
					}
				}
			case "full bulk":
				if len(data["cams"].([]any)) != 1 {
					t.Fatal("expected flat cams array")
				}
			case "partial validation":
				cams := data["cams"].(map[string]any)
				succeeded, failed := cams["succeeded"].([]any), cams["failed"].([]any)
				if len(succeeded) != 2 || succeeded[0].(map[string]any)["id"] != float64(10) || succeeded[1].(map[string]any)["id"] != float64(11) ||
					len(failed) != 2 || failed[0].(map[string]any)["id"] != float64(1) || failed[1].(map[string]any)["id"] != float64(2) {
					t.Fatal("bulk result did not preserve order and error indices")
				}
			case "all invalid":
				assertSessionItemJSON(t, data, `{"cams":{"succeeded":[],"failed":[{"id":0,"error":{"error":"Validation error","fields":{"data":{"error":"type mismatch","type":"object","actual_type":"string"}}}}]}}`)
			case "database failure":
				assertSessionItemJSON(t, data, `{}`)
			}
		})
	}
}

func TestCameraCreateSharesWriteLimit(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	repo := &stubCameraCreates{stubSessions: stubSessions{p: store.Principal{UserID: 7}}}
	h, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= 20; i++ {
		path, body := "/v1/cams", `{"data":{"cam":`+cameraCreateGood+`}}`
		if i%2 == 1 {
			path, body = "/v1/cams/bulk", `{"data":{"cams":[`+cameraCreateGood+`]}}`
		}
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer example")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if i < 20 {
			checkSessionItemEnvelope(t, w, 201, "039")
		} else {
			checkSessionItemEnvelope(t, w, 429, "321")
			if w.Header().Get("Retry-After") == "" {
				t.Fatal("rate limit response missing Retry-After")
			}
		}
	}
	if repo.calls != 20 {
		t.Fatalf("expected 20 repository calls, got %d", repo.calls)
	}
}
