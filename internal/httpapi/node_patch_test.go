package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubNodePatch struct {
	stubSessions
	id       string
	policies []store.NodeCapabilityPolicy
	err      error
}

func (s *stubNodePatch) PatchNodeCapabilities(_ context.Context, _ store.Principal, id string, policies []store.NodeCapabilityPolicy, _ time.Time) (map[string]store.NodeCapability, int64, error) {
	s.id, s.policies = id, policies
	return map[string]store.NodeCapability{"hls": {Supported: true, Enabled: true}}, 8, s.err
}

func TestNodeCapabilityPatchHTTP(t *testing.T) {
	const path = "/v1/nodes/node-test/node_capabilities"
	const valid = `{"data":{"node_capabilities":{"motion":{"enabled":false,"capacity":0},"hls":{"capacity":null}}}}`
	for _, tc := range []struct {
		name, path, body, role, code string
		status                       int
		err                          error
		called                       bool
	}{
		{"edited", path, valid, "admin", "002", 200, nil, true},
		{"forbidden", path, valid, "user", "186", 403, nil, false},
		{"missing node", path, valid, "admin", "215", 404, store.ErrNodeNotFound, true},
		{"bad configuration", path, valid, "admin", "269", 422, store.ErrInvalidNodeConfiguration, true},
		{"unknown capability", path, valid, "admin", "295", 422, &store.UnknownNodeCapabilitiesError{Names: []string{"a", "z"}}, true},
		{"validation from store", path, valid, "admin", "269", 422, &store.InvalidNodeCapabilityPolicyError{Name: "motion", Reason: "Invalid capability capacity"}, true},
		{"missing map", path, `{"data":{}}`, "admin", "269", 422, nil, false},
		{"null map", path, `{"data":{"node_capabilities":null}}`, "admin", "269", 422, nil, false},
		{"non-map policy", path, `{"data":{"node_capabilities":{"motion":false,"hls":null,"secret":"hidden"}}}`, "admin", "269", 422, nil, false},
		{"malformed JSON", path, `{`, "admin", "063", 400, nil, false},
		{"invalid query", path + "?partial_allowed=bad", valid, "admin", "066", 400, nil, false},
		{"options over query", path + "?partial_allowed=bad", `{"data":{"node_capabilities":{}},"options":{"partial_allowed":true}}`, "admin", "002", 200, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubNodePatch{stubSessions: stubSessions{p: store.Principal{UserID: 1, Role: tc.role}}, err: tc.err}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPatch, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Authorization", "Bearer example")
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			var body struct {
				Code     string         `json:"code"`
				Metadata map[string]any `json:"metadata"`
				Data     map[string]any `json:"data"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body.Code != tc.code || (repo.id == "node-test") != tc.called {
				t.Fatalf("unexpected result %d %s (called for %q)", w.Code, w.Body, repo.id)
			}
			if tc.code == "002" && (body.Metadata["revision"] != float64(8) || body.Metadata["restart_required"] != true || w.Header().Get("Cache-Control") != "no-store, no-cache, must-revalidate, max-age=0") {
				t.Fatalf("bad success response %v %s", w.Header(), w.Body)
			}
			if tc.code == "002" {
				caps, ok := body.Data["node_capabilities"].(map[string]any)
				if !ok || len(caps) != 1 || !strings.Contains(w.Body.String(), `"hls":{"supported":true,"enabled":true,"capacity":null}`) {
					t.Fatalf("bad capability map: %s", w.Body)
				}
			}
			switch tc.name {
			case "edited":
				if len(repo.policies) != 2 || repo.policies[0].Name != "motion" || repo.policies[0].Values["capacity"] != json.Number("0") || repo.policies[0].Values["enabled"] != false || repo.policies[1].Name != "hls" || len(repo.policies[1].Values) != 1 || repo.policies[1].Values["capacity"] != nil {
					t.Fatalf("unexpected policies: %#v", repo.policies)
				}
			case "non-map policy":
				if !strings.Contains(w.Body.String(), `"value":false`) || !strings.Contains(w.Body.String(), `"value":null`) || strings.Contains(w.Body.String(), "hidden") {
					t.Fatalf("unexpected schema error: %s", w.Body)
				}
			case "unknown capability":
				if !strings.Contains(w.Body.String(), `"capabilities":{"error":"contains unknown capabilities","value":["a","z"]}`) {
					t.Fatalf("unexpected unknown capability error: %s", w.Body)
				}
			}
		})
	}
}

func TestNodeCapabilityPatchRateLimit(t *testing.T) {
	repo := &stubNodePatch{stubSessions: stubSessions{p: store.Principal{UserID: 1, Role: "admin"}}}
	h, err := newServer("", func() time.Time { return time.Unix(100, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/v1/nodes/node-test/node_capabilities"
	for i := 0; i < 31; i++ {
		r := httptest.NewRequest(http.MethodPatch, path, strings.NewReader(`{"data":{"node_capabilities":{}}}`))
		r.Header.Set("Authorization", "Bearer example")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if i < 30 {
			if w.Code != http.StatusOK {
				t.Fatalf("attempt %d: unexpected response %d %s", i+1, w.Code, w.Body)
			}
		} else if w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), `"code":"321"`) || w.Header().Get("Cursed-Rate-Limit-Policy") != "30;w=60" {
			t.Fatalf("unexpected rate limit %d %v %s", w.Code, w.Header(), w.Body)
		}
	}
}
