package httpapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ connectionDiscoveryRepository = store.Store{}

type connectionDiscoveryStub struct {
	stubConnectionRead
	checks int
}

func (s *connectionDiscoveryStub) AuthenticateDiscovery(_ context.Context, token, _ string, _ time.Time) (store.Principal, error) {
	switch token {
	case "valid":
		return store.Principal{SessionID: 1, UserID: 2, Role: "user"}, nil
	case "expired":
		return store.Principal{}, store.ErrTokenExpired
	default:
		return store.Principal{}, store.ErrTokenInvalid
	}
}

func (s *connectionDiscoveryStub) CheckConnectionDiscovery(_ context.Context, p store.Principal, id int64) error {
	s.checks++
	if p.UserID == 2 && p.SessionID == 1 && id == 10 {
		return nil
	}
	if id == 11 {
		return store.ErrForbidden
	}
	if id == 12 {
		return store.ErrNoDB
	}
	return store.ErrConnectionNotFound
}

func TestConnectionDiscovery(t *testing.T) {
	repo := &connectionDiscoveryStub{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/connections", "/v1/connections/10"} {
		url := serviceSchemaPrefix + path
		w, body := discoveryRequest(t, s, "OPTIONS", path+"?search=private-value", "Bearer valid")
		h := w.Header()
		if w.Code != 200 || h.Get("Allow") != "GET, OPTIONS" || h.Get("Cursed-Auth") != "bearer" || h.Get("Cursed-Schema-Url") != url || h.Get("Cache-Control") != "private, no-store" || h.Get("Cursed-Bulk") != "off" || strings.Contains(w.Body.String(), "private-value") {
			t.Fatalf("OPTIONS: %v %s", h, w.Body)
		}
		assertSessionItemJSON(t, body.Data["endpoint"].(object)["methods"], `["GET","OPTIONS"]`)
		w, body = discoveryRequest(t, s, "GET", url+"?filter=private-value", "Bearer valid")
		if w.Code != 200 || body.Code != "000" || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("schema: %v %s", w.Header(), w.Body)
		}
		for _, forbidden := range []string{"private-value", "password", "access_secret", "access_id", "tuya_uid", "contract", "credentials", "tuya_cloud", "partial_allowed"} {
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
		var connection object
		if path == "/v1/connections" {
			assertSessionItemJSON(t, schema["path_parameters"], `{}`)
			query := get["query"].(object)
			assertSessionItemJSON(t, query["limit"], `{"required":false,"schema":{"type":"integer","minimum":1,"maximum":255,"default":25}}`)
			if schema["path_template"] != path || len(query) != 8 || query["filter"] == nil || len(results) != 2 || results[1].(object)["code"] != "019" || data["settings"] == nil || h.Get("Cursed-Paging-Max-Limit") != "255" || h.Get("Cursed-Search") != "on" || h.Get("Cursed-Paging") != "on" || !strings.Contains(h.Get("Cursed-Supported-Functions"), "GET.filter") {
				t.Fatalf("unexpected list contract: %v %v", h, get)
			}
			connection = data["connections"].(object)["items"].(object)
		} else {
			assertSessionItemJSON(t, schema["path_parameters"], `{"connection_id":{"required":true,"type":"integer"}}`)
			if schema["path_template"] != "/v1/connections/{connection_id}" || get["query"] != nil || len(results) != 1 || len(data) != 1 || h.Get("Cursed-Supported-Functions") != "none" || h.Get("Cursed-Paging") != "off" || h.Get("Cursed-Search") != "off" {
				t.Fatalf("unexpected detail contract: %v %v", h, get)
			}
			connection = data["connection"].(object)
		}
		props := connection["properties"].(object)
		if len(props) != 12 || len(connection["required"].([]any)) != 12 {
			t.Fatalf("bad connection fields: %v", connection)
		}
		assertSessionItemJSON(t, props["meta"], `{"type":"object"}`)
		assertSessionItemJSON(t, props["last_sync_error"], `{"type":["string","null"]}`)
		assertSessionItemJSON(t, props["last_synced_at"], `{"type":["integer","null"]}`)
		w, body = discoveryRequest(t, s, "POST", url, "Bearer valid")
		if w.Code != 405 || body.Code != "226" || w.Header().Get("Allow") != "GET" || len(body.Data) != 0 {
			t.Fatalf("unsupported schema method: %v %s", w.Header(), w.Body)
		}
	}
	if repo.checks != 2 || repo.gotToken != "" || repo.listed != 0 || repo.retrieved != 0 {
		t.Fatalf("unexpected auth or repository calls: %+v", repo)
	}
}

func TestConnectionDiscoveryVisibility(t *testing.T) {
	repo := &connectionDiscoveryStub{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ suffix, auth, code string }{
		{"", "", "177"}, {"", "Bearer invalid", "167"}, {"/10", "Bearer expired", "170"},
		{"/11", "Bearer valid", "215"}, {"/99", "Bearer valid", "215"},
		{"/bad", "Bearer valid", "215"}, {"/12", "Bearer valid", "332"},
	} {
		path := "/v1/connections" + tc.suffix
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
	if repo.checks != 6 || repo.gotToken != "" || repo.listed != 0 || repo.retrieved != 0 {
		t.Fatalf("unexpected calls: %+v", repo)
	}
}

func TestConnectionDiscoveryDisabled(t *testing.T) {
	for _, repo := range []SessionRepository{nil, &stubSessions{}, &connectionDiscoveryStub{}} {
		s, err := newServer("", time.Now, repo)
		if err != nil {
			t.Fatal(err)
		}
		paths := []string{"/bulk", "/bulk/10,11", "/10/sync", "/10%2Fsync", "/10/", "/"}
		if _, ok := repo.(connectionReadRepository); !ok {
			paths = append(paths, "", "/10")
		}
		for _, suffix := range paths {
			path := "/v1/connections" + suffix
			for method, target := range map[string]string{"OPTIONS": path, "GET": serviceSchemaPrefix + path} {
				w, body := discoveryRequest(t, s, method, target, "Bearer valid")
				if w.Code != 404 || body.Code != "217" || len(body.Data) != 0 || w.Header().Get("Cursed-Schema-Url") != "" {
					t.Fatalf("%s %s: %v %s", method, target, w.Header(), w.Body)
				}
			}
		}
	}
	repo := &stubConnectionRead{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	_, body := discoveryRequest(t, s, "GET", serviceSchemaPrefix+"/v1/connections/10", "Bearer valid")
	if body.Code != "167" || repo.gotToken != "" || repo.retrieved != 0 {
		t.Fatalf("missing discovery auth failed open: %v", body)
	}
}
