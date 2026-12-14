package httpapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ switchDiscoveryRepository = store.Store{}

type switchDiscoveryStub struct {
	stubSwitchItem
	visibilityChecks int
}

func (s *switchDiscoveryStub) AuthenticateDiscovery(_ context.Context, token, _ string, _ time.Time) (store.Principal, error) {
	switch token {
	case "valid":
		return store.Principal{SessionID: 1, UserID: 2, Role: "user"}, nil
	case "expired":
		return store.Principal{}, store.ErrTokenExpired
	default:
		return store.Principal{}, store.ErrTokenInvalid
	}
}

func (s *switchDiscoveryStub) CheckSwitchDiscovery(_ context.Context, p store.Principal, id int64) error {
	s.visibilityChecks++
	if p.UserID == 2 && p.SessionID == 1 && id == 10 {
		return nil
	}
	switch id {
	case 11:
		return store.ErrForbidden
	case 12:
		return store.ErrNoDB
	default:
		return store.ErrSwitchNotFound
	}
}

func (s *switchDiscoveryStub) assertCalls(t *testing.T, want int) {
	t.Helper()
	if s.visibilityChecks != want || s.gotToken != "" || s.listCalls+s.bulkCalls+s.checks+s.shared != 0 {
		t.Fatalf("unexpected calls: %+v", s)
	}
}

func TestSwitchDiscovery(t *testing.T) {
	repo := &switchDiscoveryStub{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/switches", "/v1/switches/10"} {
		url := serviceSchemaPrefix + path
		w, body := discoveryRequest(t, s, "OPTIONS", path+"?token=private-value", "Bearer valid")
		h := w.Header()
		if w.Code != 200 || h.Get("Allow") != "GET, OPTIONS" || h.Get("Cursed-Auth") != "bearer" || h.Get("Cursed-Schema-Url") != url || h.Get("Cache-Control") != "private, no-store" || h.Get("Cursed-Bulk") != "off" || strings.Contains(w.Body.String(), "private-value") {
			t.Fatalf("OPTIONS: %v %s", h, w.Body)
		}
		assertSessionItemJSON(t, body.Data["endpoint"].(object)["methods"], `["GET","OPTIONS"]`)
		w, body = discoveryRequest(t, s, "GET", url+"?search=private-value", "Bearer valid")
		if w.Code != 200 || body.Code != "000" || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("schema: %v %s", w.Header(), w.Body)
		}
		for _, forbidden := range []string{"private-value", "control_metadata", "password", "credentials", "local_key", "access_secret", "partial_allowed"} {
			if strings.Contains(w.Body.String(), forbidden) {
				t.Fatalf("schema leaked %q", forbidden)
			}
		}
		schema := body.Data["schema"].(object)
		methods := schema["methods"].(object)
		if len(methods) != 1 || methods["GET"] == nil {
			t.Fatalf("unexpected methods: %v", methods)
		}
		get := methods["GET"].(object)
		results := get["responses"].(object)["200"].([]any)
		data := results[0].(object)["body_schema"].(object)["properties"].(object)["data"].(object)["properties"].(object)
		var item object
		if path == "/v1/switches" {
			assertSessionItemJSON(t, schema["path_parameters"], `{}`)
			query := get["query"].(object)
			assertSessionItemJSON(t, query["limit"], `{"required":false,"schema":{"type":"integer","minimum":1,"maximum":255,"default":25}}`)
			if schema["path_template"] != path || len(query) != 7 || query["filter"] != nil || len(results) != 2 || results[1].(object)["code"] != "019" || data["settings"] == nil || h.Get("Cursed-Paging-Max-Limit") != "255" || h.Get("Cursed-Search") != "on" || h.Get("Cursed-Paging") != "on" || h.Get("Cursed-Supported-Functions") != "GET.limit,GET.offset,GET.sort_by,GET.order,GET.search,GET.search_method,GET.search_column,GET.multi_search,GET.pagination" {
				t.Fatalf("unexpected list contract: %v %v", h, get)
			}
			item = data["switches"].(object)["items"].(object)
		} else {
			assertSessionItemJSON(t, schema["path_parameters"], `{"switch_id":{"required":true,"type":"integer"}}`)
			if schema["path_template"] != "/v1/switches/{switch_id}" || get["query"] != nil || len(results) != 1 || len(data) != 1 || h.Get("Cursed-Supported-Functions") != "none" || h.Get("Cursed-Paging") != "off" || h.Get("Cursed-Search") != "off" {
				t.Fatalf("unexpected detail contract: %v %v", h, get)
			}
			item = data["switch"].(object)
		}
		props := item["properties"].(object)
		assertSessionItemJSON(t, props["control_protocol"], `{"type":["string","null"]}`)
		assertSessionItemJSON(t, props["last_used"], `{"type":["integer","null"]}`)
		child := props["children"].(object)["items"].(object)["properties"].(object)
		assertSessionItemJSON(t, child["children"], `{"type":"null"}`)
		w, body = discoveryRequest(t, s, "POST", url, "Bearer valid")
		if w.Code != 405 || body.Code != "226" || w.Header().Get("Allow") != "GET" || len(body.Data) != 0 {
			t.Fatalf("unsupported schema method: %v %s", w.Header(), w.Body)
		}
	}
	repo.assertCalls(t, 2)
	if len(s.switchReadLimit.buckets) != 0 || len(s.switchStateReadLimit.buckets) != 0 {
		t.Fatal("discovery consumed a switch read budget")
	}
}

func TestSwitchDiscoveryRequiresReadOnlyAuth(t *testing.T) {
	repo := &stubSwitchItem{}
	repo.p = store.Principal{SessionID: 1, UserID: 2}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/switches", "/v1/switches/10"} {
		_, body := discoveryRequest(t, s, "GET", serviceSchemaPrefix+path, "Bearer valid")
		if body.Code != "167" || repo.gotToken != "" || repo.listCalls+repo.bulkCalls != 0 {
			t.Fatalf("missing discovery auth failed open: %v", body)
		}
	}
}

func TestSwitchDiscoveryVisibility(t *testing.T) {
	repo := &switchDiscoveryStub{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ suffix, auth, code string }{
		{"", "", "177"}, {"", "Bearer invalid", "167"}, {"/10", "Bearer expired", "170"},
		{"/10?token=valid", "", "177"}, {"/11", "Bearer valid", "215"}, {"/99", "Bearer valid", "215"},
		{"/bad", "Bearer valid", "215"}, {"/12", "Bearer valid", "332"},
	} {
		path := "/v1/switches" + tc.suffix
		w, body := discoveryRequest(t, s, "OPTIONS", path, tc.auth)
		if w.Code != 200 || w.Header().Get("Allow") != "OPTIONS" || w.Header().Get("Cursed-Schema-Url") != "" || w.Header().Get("Cursed-Supported-Functions") != "none" {
			t.Fatalf("exposed protected metadata: %v %s", w.Header(), w.Body)
		}
		assertSessionItemJSON(t, body.Data["endpoint"].(object)["methods"], `["OPTIONS"]`)
		w, body = discoveryRequest(t, s, "GET", serviceSchemaPrefix+path, tc.auth)
		if body.Code != tc.code || len(body.Data) != 0 || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("unexpected schema denial: %v %s", w.Header(), w.Body)
		}
	}
	repo.assertCalls(t, 6)
}

func TestSwitchDiscoveryDisabled(t *testing.T) {
	for _, repo := range []SessionRepository{nil, &stubSessions{}, &stubSwitchRead{}, &switchDiscoveryStub{}} {
		s, err := newServer("", time.Now, repo)
		if err != nil {
			t.Fatal(err)
		}
		paths := []string{"/bulk", "/bulk/10,11", "/10/state", "/10/open", "/10%2Fstate", "/10/", "/"}
		if _, ok := repo.(switchReadRepository); !ok {
			paths = append(paths, "")
		}
		if _, ok := repo.(switchItemRepository); !ok {
			paths = append(paths, "/10")
		}
		for _, suffix := range paths {
			path := "/v1/switches" + suffix
			for method, target := range map[string]string{"OPTIONS": path, "GET": serviceSchemaPrefix + path} {
				w, body := discoveryRequest(t, s, method, target, "Bearer valid")
				if w.Code != 404 || body.Code != "217" || len(body.Data) != 0 || w.Header().Get("Cursed-Schema-Url") != "" {
					t.Fatalf("%s %s: %v %s", method, target, w.Header(), w.Body)
				}
			}
		}
	}
}
