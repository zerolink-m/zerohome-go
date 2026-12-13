package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type clusterReadStub struct {
	stubSessions
	called string
	query  store.RuntimeQuery
	now    int64
}

func (s *clusterReadStub) ReadClusterStatus(_ context.Context, _ store.Principal, id string, now int64) (store.ClusterStatus, error) {
	s.called, s.now = "cluster", now
	return store.ClusterStatus{NodeID: id, Nodes: []store.ClusterNode{}, Assignments: []store.ClusterAssignment{}, Unassigned: []store.ClusterUnassigned{}}, nil
}

func (s *clusterReadStub) ListAssignments(_ context.Context, _ store.Principal, q store.RuntimeQuery) ([]store.Assignment, int, error) {
	s.called, s.query = "list", q
	if q.Offset != 0 {
		return nil, 1, nil
	}
	return []store.Assignment{{Function: "ingest", ResourceID: 7, ExpiresAt: 100}}, 1, nil
}

func (s *clusterReadStub) GetAssignment(_ context.Context, _ store.Principal, fn string, id int64) (store.Assignment, error) {
	s.called = "item"
	if fn != "ingest" || id != 7 {
		return store.Assignment{}, store.ErrAssignmentNotFound
	}
	return store.Assignment{Function: fn, ResourceID: id, ExpiresAt: 100}, nil
}

func TestClusterReadRoutes(t *testing.T) {
	for _, tc := range []struct {
		method, path, role, code, call, wire string
		status                               int
	}{
		{"GET", "/v1/cluster", "admin", "000", "cluster", `"cluster_enabled":false`, 200},
		{"GET", "/v1/cluster", "user", "186", "", "", 403},
		{"GET", "/v1/assignments", "user", "186", "", "", 403},
		{"GET", "/v1/assignments/ingest/7", "user", "186", "", "", 403},
		{"GET", "/v1/assignments?sort_by=function,resource_id&order=DESC&search=ing&search_column=function", "admin", "000", "list", `"order":"desc,desc"`, 200},
		{"GET", "/v1/assignments?offset=2", "admin", "019", "list", `"assignments":[]`, 200},
		{"GET", "/v1/assignments?filter=", "admin", "153", "", "", 400},
		{"GET", "/v1/assignments?expand=", "admin", "351", "", "", 501},
		{"GET", "/v1/assignments?search=secret&search_column=holder", "admin", "127", "", "", 400},
		{"GET", "/v1/assignments/ingest/7", "admin", "000", "item", `"owner_node_id":null`, 200},
		{"GET", "/v1/assignments/ingest/-1", "admin", "215", "item", "Assignment not found", 404},
		{"GET", "/v1/assignments/ingest/bad", "admin", "269", "", `"resource_id"`, 422},
		{"PATCH", "/v1/assignments/ingest/7", "admin", "226", "", "", 405},
	} {
		t.Run(tc.method+tc.path+tc.role, func(t *testing.T) {
			repo := &clusterReadStub{stubSessions: stubSessions{p: store.Principal{UserID: 1, Role: tc.role}}}
			h, err := newServer("", func() time.Time { return time.Unix(99, 0) }, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(tc.method, tc.path, nil)
			r.Header.Set("Authorization", "Bearer example")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			var reply struct{ Code string }
			if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || reply.Code != tc.code || repo.called != tc.call || !strings.Contains(w.Body.String(), tc.wire) {
				t.Fatalf("got HTTP %d (%s), repository call %q; body %s", w.Code, reply.Code, repo.called, w.Body)
			}
			if tc.method == "GET" && w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("bad cache headers: %v", w.Header())
			}
			if tc.call == "cluster" && repo.now != 99 {
				t.Fatalf("wrong clock propagated: %d", repo.now)
			}
			if tc.call == "list" && tc.status == 200 && tc.code == "000" && (len(repo.query.Sort) != 2 || !repo.query.Sort[1].Desc || len(repo.query.Search) != 1 || repo.query.Search[0].Method != "include") {
				t.Fatalf("wrong assignment query %+v", repo.query)
			}
		})
	}
}

func TestClusterReadLimiters(t *testing.T) {
	repo := &clusterReadStub{stubSessions: stubSessions{p: store.Principal{UserID: 1, Role: "admin"}}}
	h, err := newServer("", func() time.Time { return time.Unix(100, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(path string, authenticate bool) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", path, nil)
		if authenticate {
			r.Header.Set("Authorization", "Bearer example")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for range 20 {
		if w := request("/v1/cluster", false); w.Code != 401 {
			t.Fatalf("anonymous cluster got %d: %s", w.Code, w.Body)
		}
	}
	if w := request("/v1/cluster", true); w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"321"`) || w.Header().Get("Retry-After") == "" {
		t.Fatalf("cluster budget not enforced: %d %v %s", w.Code, w.Header(), w.Body)
	}
	for range 60 {
		if w := request("/v1/assignments", true); w.Code != 200 {
			t.Fatalf("assignment budget not independent: %d %s", w.Code, w.Body)
		}
	}
	if w := request("/v1/assignments/ingest/7", true); w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"321"`) {
		t.Fatalf("item did not share assignment budget: %d %s", w.Code, w.Body)
	}
}

func TestClusterReadLocalIdentityNeverCreatesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node-id")
	t.Setenv("BOOTSTRAP_NODE_ID", " fallback ")
	if id, err := clusterLocalNodeID(path); err != nil || id != "fallback" {
		t.Fatalf("missing-file fallback = %q; %v", id, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("identity must not be created, stat returned %v", err)
	}
	for _, tc := range []struct{ file, id string }{
		{`{"node_id":"registered","state":"pending","private":"ignore"}`, "registered"},
		{" legacy\n", "legacy"},
		{strings.Repeat("é", 65), strings.Repeat("é", 64)},
		{`{"state":"pending","private":"ignore"}`, ""},
		{strings.Repeat("x", 4097), ""},
	} {
		if err := os.WriteFile(path, []byte(tc.file), 0600); err != nil {
			t.Fatal(err)
		}
		if id, err := clusterLocalNodeID(path); id != tc.id || (err != nil) != (tc.id == "") {
			t.Fatalf("identity = %q; %v (want %q)", id, err, tc.id)
		}
	}
	fifo := filepath.Join(t.TempDir(), "not-a-regular-file")
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := clusterLocalNodeID(fifo); err == nil {
		t.Fatal("FIFO accepted as an identity file")
	}
}
