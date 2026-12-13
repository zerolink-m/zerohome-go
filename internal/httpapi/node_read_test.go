package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubNodes struct {
	stubSessions
	read   bool
	listed bool
	query  store.RuntimeQuery
}

func (s *stubNodes) ReadNodeConfiguration(_ context.Context, _ store.Principal, id string) (store.NodeConfiguration, int64, error) {
	s.read = true
	if id == "absent" {
		return store.NodeConfiguration{}, 0, store.ErrNodeNotFound
	}
	return store.NodeConfiguration{ID: id, Settings: map[string]json.RawMessage{"WEBRTC_UDP_PORT_MIN": json.RawMessage(`4000`)}, Capabilities: map[string]store.NodeCapability{"hls": {Supported: true}}}, 7, nil
}

func (s *stubNodes) ListNodeConfigurations(_ context.Context, _ store.Principal, q store.RuntimeQuery) ([]store.NodeConfiguration, int, error) {
	s.listed = true
	s.query = q
	return []store.NodeConfiguration{{ID: "node-test"}}, 1, nil
}

func TestNodeReads(t *testing.T) {
	for _, tc := range []struct {
		path, role, code                 string
		status                           int
		wantRead, wantList, wantRevision bool
	}{
		{"/v1/nodes", "user", "186", 403, false, false, false},
		{"/v1/nodes?search=node&search_column=node_id", "admin", "000", 200, false, true, false},
		{"/v1/nodes/node-test", "admin", "000", 200, true, false, false},
		{"/v1/nodes/node-test/node_settings", "admin", "000", 200, true, false, true},
		{"/v1/nodes/node-test/node_capabilities", "admin", "000", 200, true, false, true},
		{"/v1/nodes/absent", "admin", "215", 404, true, false, false},
	} {
		t.Run(tc.role+tc.path, func(t *testing.T) {
			repo := &stubNodes{stubSessions: stubSessions{p: store.Principal{UserID: 1, Role: tc.role}}}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest("GET", tc.path, nil)
			r.Header.Set("Authorization", "Bearer example")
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
			if w.Code != tc.status || body.Code != tc.code || repo.read != tc.wantRead || repo.listed != tc.wantList {
				t.Fatalf("unexpected response %d %s", w.Code, w.Body)
			}
			if tc.wantRevision {
				if body.Metadata["revision"] != float64(7) || w.Header().Get("Cache-Control") != "private, no-store" {
					t.Fatalf("missing revision or cache header: %v %s", w.Header(), w.Body)
				}
				key := tc.path[strings.LastIndex(tc.path, "/")+1:]
				if body.Data[key] == nil {
					t.Fatalf("missing %s", key)
				}
			} else if body.Metadata["revision"] != nil {
				t.Fatalf("unexpected revision: %s", w.Body)
			}
			if tc.wantList && (len(repo.query.Search) != 1 || repo.query.Search[0].Field != "node_id") {
				t.Fatal("node query ignored")
			}
		})
	}
}
