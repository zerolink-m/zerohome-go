package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestServiceRoutes(t *testing.T) {
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, code string
		status             int
		data               map[string]any
	}{
		{"GET", "/v1/health", "000", 200, map[string]any{"status": "ok"}},
		{"GET", "/v1/version", "000", 200, map[string]any{"version": map[string]any{
			"api": "v1", "supported": []any{"v1"}, "cursed": "1.2", "app": "5.5.2",
		}}},
		{"OPTIONS", "/v1/version", "000", 200, map[string]any{"endpoint": map[string]any{
			"path": "/v1/version", "methods": []any{"GET", "OPTIONS"}, "supported_functions": []any{},
		}}},
		{"POST", "/v1/health", "226", 405, map[string]any{}},
		{"GET", "/v1/not-ported", "217", 404, map[string]any{}},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, nil)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body)
			}
			var envelope struct {
				Code                  string
				CodeDetail            string `json:"code_detail"`
				Error, Metadata, Data map[string]any
			}
			if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil {
				t.Fatal(err)
			}
			if envelope.Code != tc.code || envelope.CodeDetail == "" || !reflect.DeepEqual(envelope.Data, tc.data) || envelope.Error == nil {
				t.Fatalf("invalid envelope: %s", w.Body)
			}
			h := w.Header()
			rid := h.Get("Cursed-Request-Id")
			if h.Get("Cursed-Version") != "1.2" || h.Get("Cursed-Code") != "" || len(rid) != 36 || envelope.Metadata["request_id"] != rid || envelope.Metadata["cursed_version"] != "1.2" {
				t.Fatalf("invalid headers/metadata: %v %v", h, envelope.Metadata)
			}
			if tc.method == http.MethodOptions {
				if h.Get("Allow") != "GET, OPTIONS" || h.Get("Cache-Control") != "private, no-store" || h.Get("Cursed-Supported-Functions") != "none" {
					t.Fatalf("unexpected OPTIONS headers: %v", h)
				}
			} else if h.Get("Cache-Control") != "no-store, no-cache, must-revalidate, max-age=0" {
				t.Fatalf("unexpected cache headers: %v", h)
			}
		})
	}
}

func TestGlobalLimit(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	s, err := newServer("", func() time.Time { return now }, nil)
	if err != nil {
		t.Fatal(err)
	}
	request := func(host string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "/v1/health", nil)
		r.RemoteAddr = host + ":12345"
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}
	for range capacity {
		if w := request("192.0.2.1"); w.Code != 200 {
			t.Fatalf("premature limit: %d %s", w.Code, w.Body)
		}
	}
	if w := request("192.0.2.1"); w.Code != 429 || w.Header().Get("Retry-After") != "1" || w.Header().Get("Cursed-Rate-Limit-Remaining") != "0" {
		t.Fatalf("invalid limit response: %d %v %s", w.Code, w.Header(), w.Body)
	}
	if w := request("192.0.2.2"); w.Code != 200 {
		t.Fatalf("independent client got %d", w.Code)
	}
	now = now.Add(200 * time.Millisecond)
	if w := request("192.0.2.1"); w.Code != 200 {
		t.Fatalf("expected one refilled point, got %d", w.Code)
	}
}
