package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
)

type clientConfigEnvelope struct {
	Code       string         `json:"code"`
	CodeDetail string         `json:"code_detail"`
	Data       map[string]any `json:"data"`
	Error      map[string]any `json:"error"`
	Metadata   map[string]any `json:"metadata"`
}

func requestClientConfig(t *testing.T, h http.Handler, method, target, ip string) (*httptest.ResponseRecorder, clientConfigEnvelope) {
	t.Helper()
	r := httptest.NewRequest(method, target, nil)
	r.Header.Set("X-Client-Version", "v1.1.1-Alpha")
	if ip != "" {
		r.RemoteAddr = ip
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body clientConfigEnvelope
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s %s: status=%d decoding %s: %v", method, target, w.Code, w.Body, err)
	}
	return w, body
}

func TestClientConfigRoutes(t *testing.T) {
	const version = "5.5.2-local"
	s, err := newServer(version, func() time.Time { return time.Unix(1_750_000_000, 900_000_000) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s
	for _, tc := range []struct {
		name, target, code string
		status             int
		data               map[string]any
	}{
		{"frontend", "/v1/config/frontend", "000", 200, map[string]any{"config": map[string]any{"version": version}}},
		{"time", "/v1/config/time", "000", 200, map[string]any{"time": float64(1_750_000_000)}},
		{"compatible", "/v1/config?v=v03.5.1-Release", "000", 200, map[string]any{"config": map[string]any{"version": "v03.5.1-Release", "actual_version": version}}},
		{"duplicate uses last", "/v1/config?v=bad&%76=v1.1.1-Alpha", "000", 200, map[string]any{"config": map[string]any{"version": "v1.1.1-Alpha", "actual_version": version}}},
		{"unicode digits and terminal newline", "/v1/config?v=v%D9%A1.1.1-Beta%0A", "000", 200, map[string]any{"config": map[string]any{"version": "v١.1.1-Beta\n", "actual_version": version}}},
		{"missing", "/v1/config", "387", 403, nil},
		{"wrong query key", "/v1/config?x-client-version=v1.1.1-Alpha", "387", 403, nil},
		{"invalid", "/v1/config?v=1.2.3", "059", 400, nil},
		{"bare", "/v1/config?v", "059", 400, nil},
		{"empty", "/v1/config?v=", "059", 400, nil},
		{"wrong case", "/v1/config?v=v1.2.3-release", "059", 400, nil},
		{"out of range", "/v1/config?v=v100.2.3-Release", "059", 400, nil},
		{"bad escape", "/v1/config?v=v1.2.3-Release%XX", "059", 400, nil},
		{"semicolon stays in value", "/v1/config?v=v1.2.3-Release;extra=1", "059", 400, nil},
		{"streams remain unported", "/v1/config/frontend/supported_streams", "217", 404, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, body := requestClientConfig(t, h, http.MethodGet, tc.target, "")
			if w.Code != tc.status || body.Code != tc.code {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
			if tc.data != nil && !reflect.DeepEqual(body.Data, tc.data) || tc.data == nil && (body.Data == nil || len(body.Data) != 0) {
				t.Fatalf("data=%#v, want %#v", body.Data, tc.data)
			}
			if id := w.Header().Get("Cursed-Request-Id"); id == "" || body.Metadata["request_id"] != id {
				t.Fatalf("request ID header=%q metadata=%#v", id, body.Metadata)
			}
			if tc.code == "059" {
				want := map[string]any{"error": "Параметр v имеет неверный формат", "query": map[string]any{"v": map[string]any{
					"error": "must match vMAJOR.MINOR.PATCH-Release|Beta|Alpha",
				}}}
				if !reflect.DeepEqual(body.Error, want) {
					t.Fatalf("error=%#v, want %#v", body.Error, want)
				}
			}
			if tc.code == "387" && (body.CodeDetail != "The frontend version is outdated: update required." || body.Error["error"] != "Требуется обновление фронтенда") {
				t.Fatalf("unexpected update-required envelope: %s", w.Body)
			}
		})
	}
	w, body := requestClientConfig(t, h, http.MethodPost, clientConfigPath, "")
	if w.Code != 405 || body.Code != "226" || w.Header().Get("Allow") != "GET, OPTIONS" {
		t.Fatalf("POST: status=%d allow=%q body=%s", w.Code, w.Header().Get("Allow"), w.Body)
	}
}

func TestClientConfigVersionPolicy(t *testing.T) {
	rules, err := parseFrontendRules([]byte(`{"versions":{
		"v3.(0-9).*-*":67,
		"v3.(0-4).*-*":5,
		"v3.(2-2).*-Beta":0,
		"v3.2.*-*":67,
		"v4.0.*-*":99,
		"v5.(1-4).*-*":67,
		"v5.(2-3).(3-4)-*":5,
		"v6.2.(0-6)-*":67,
		"v6.2.(0-3)-*":5
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	api, err := cursedapi.New(CursedVersion)
	if err != nil {
		t.Fatal(err)
	}
	h := &server{api: api, now: time.Now}
	if err := h.registerClientConfigRoutes(BaselineVersion, rules); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		v, code string
		status  int
	}{
		{"v3.2.0-Beta", "000", 200},  // single-value range is exact; channel matters
		{"v3.2.0-Alpha", "387", 403}, // most exact fields
		{"v3.4.0-Release", "384", 200},
		{"v3.5.0-Release", "387", 403},
		{"v4.0.0-Release", "000", 200}, // unknown legacy code falls back to success
		{"v5.3.3-Beta", "384", 200},    // same exact count and width, fewer wildcards
		{"v6.2.3-Alpha", "384", 200},   // narrowest range
		{"v9.0.0-Release", "387", 403}, // no match
	} {
		w, body := requestClientConfig(t, h, http.MethodGet, "/v1/config?v="+tc.v, "")
		if w.Code != tc.status || body.Code != tc.code {
			t.Fatalf("%s: status=%d body=%s", tc.v, w.Code, w.Body)
		}
		if tc.code == "384" {
			want := map[string]any{"config": map[string]any{"version": tc.v, "actual_version": BaselineVersion}}
			if !reflect.DeepEqual(body.Data, want) || body.CodeDetail != "A frontend update is available." {
				t.Fatalf("unexpected update-available envelope: %s", w.Body)
			}
		}
	}
}

func TestClientConfigEndpointBudgets(t *testing.T) {
	now := time.Unix(1_750_000_000, 0)
	s, err := newServer(BaselineVersion, func() time.Time { return now }, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s
	for _, path := range []string{clientConfigTimePath, clientConfigPath + "?v=v1.2.3-Release"} {
		for i := 0; i < 20; i++ {
			w, _ := requestClientConfig(t, h, http.MethodGet, path, "")
			if w.Code != 200 {
				t.Fatalf("%s request %d: status=%d body=%s", path, i+1, w.Code, w.Body)
			}
		}
		w, body := requestClientConfig(t, h, http.MethodGet, path, "")
		if w.Code != 429 || body.Code != "321" || w.Header().Get("Retry-After") != "1" ||
			w.Header().Get("Cursed-Retry-After") != "1" || w.Header().Get("Cursed-Rate-Limit-Policy") != "20;w=10" {
			t.Fatalf("%s: unexpected limit response: %d %v %s", path, w.Code, w.Header(), w.Body)
		}
		w, _ = requestClientConfig(t, h, http.MethodGet, path, "198.51.100.1:1234")
		if w.Code != 200 {
			t.Fatalf("%s: budget leaked across clients: %s", path, w.Body)
		}
	}
	w, _ := requestClientConfig(t, h, http.MethodGet, clientConfigFrontendPath, "")
	if w.Code != 200 {
		t.Fatalf("frontend shares a budget: %s", w.Body)
	}
	now = now.Add(500 * time.Millisecond)
	w, _ = requestClientConfig(t, h, http.MethodGet, clientConfigTimePath, "")
	if w.Code != 200 {
		t.Fatalf("time budget did not refill: %s", w.Body)
	}
}
