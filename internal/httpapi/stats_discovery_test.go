package httpapi

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type statsDiscoveryStub struct{ statsStub }

func (s *statsDiscoveryStub) AuthenticateDiscovery(_ context.Context, token, _ string, _ time.Time) (store.Principal, error) {
	switch token {
	case "admin", "user":
		return store.Principal{SessionID: 1, UserID: 2, Role: token}, nil
	case "expired":
		return store.Principal{}, store.ErrTokenExpired
	default:
		return store.Principal{}, store.ErrTokenInvalid
	}
}

func (s *statsDiscoveryStub) ReadRecordingStatsCameraIDs(context.Context, store.Principal, string) ([]int64, error) {
	s.calls = append(s.calls, "recordings")
	return nil, nil
}

func TestStatsDiscovery(t *testing.T) {
	repo := &statsDiscoveryStub{}
	repo.p = store.Principal{UserID: 2, SessionID: 1, Role: "admin"}
	s, err := newServer("", func() time.Time { return time.Unix(1700000000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.recordingRoot = t.TempDir()
	var aggregate object
	for _, section := range []string{"", "system", "streams", "cameras", "recordings", "motion", "users", "errors", "performance"} {
		path := statsPath
		if section != "" {
			path += "/" + section
		}
		url := serviceSchemaPrefix + path
		for _, tc := range []struct {
			token, code string
			status      int
		}{{"", "177", 401}, {"invalid", "167", 401}, {"expired", "170", 401}, {"user", "186", 403}} {
			w := statsRequest(s, "OPTIONS", path, tc.token)
			env := checkSessionItemEnvelope(t, w, 200, "000")
			if w.Header().Get("Cursed-Schema-Url") != "" || env["data"].(object)["schema"] != nil {
				t.Fatalf("protected schema advertised: %v %s", w.Header(), w.Body)
			}
			w = statsRequest(s, "GET", url, tc.token)
			env = checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], `{}`)
		}
		w, body := discoveryRequest(t, s, "OPTIONS", path, "Bearer admin")
		if w.Code != 200 || w.Header().Get("Allow") != "GET, OPTIONS" || w.Header().Get("Cursed-Auth") != "bearer" || w.Header().Get("Cursed-Schema-Url") != url || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("OPTIONS %s: %v %s", path, w.Header(), w.Body)
		}
		assertSessionItemJSON(t, body.Data["endpoint"], `{"path":"`+path+`","methods":["GET","OPTIONS"],"supported_functions":[]}`)
		w, body = discoveryRequest(t, s, "GET", url+"?period=bad", "Bearer admin")
		if w.Code != 200 || body.Code != "000" || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("schema %s: %v %s", path, w.Header(), w.Body)
		}
		schema := body.Data["schema"].(object)
		methods := schema["methods"].(object)
		if schema["path_template"] != path || len(methods) != 1 {
			t.Fatalf("unexpected schema: %v", schema)
		}
		get := methods["GET"].(object)
		responses := get["responses"].(object)
		if section == "" || section == "motion" {
			period := get["query"].(object)["period"].(object)["schema"].(object)
			if period["default"] != 24.0 || period["minimum"] != 1.0 || period["maximum"] != 168.0 || responses["400"] == nil {
				t.Fatalf("bad period contract: %v", get)
			}
		} else if get["query"] != nil || responses["400"] != nil {
			t.Fatalf("unexpected period on %s", path)
		}
		result := responses["200"].([]any)[0].(object)["body_schema"].(object)
		props := result["properties"].(object)["data"].(object)["properties"].(object)
		if section == "" {
			aggregate = props
			if len(props) != 8 || responses["501"] != nil {
				t.Fatalf("bad aggregate: %v", get)
			}
			continue
		}
		if len(props) != 1 || props[section].(object)["type"] != "object" {
			t.Fatalf("bad projection for %s: %v", section, props)
		}
		switch section {
		case "users", "motion", "cameras", "recordings":
			assertSessionItemJSON(t, aggregate[section].(object)["type"], `["object","null"]`)
			if responses["501"] == nil {
				t.Fatalf("missing unavailable response on %s", path)
			}
		case "streams":
			active := props[section].(object)["properties"].(object)["active_streams"].(object)["properties"].(object)
			assertSessionItemJSON(t, active, `{"hls":{"type":"integer"},"legacy":{"type":"null"},"webrtc":{"type":"integer"},"fmp4":{"type":"integer"},"total":{"type":"integer"}}`)
		}
	}
	if repo.gotToken != "" || len(repo.calls) != 0 {
		t.Fatalf("discovery ran operational auth or collectors: %q %v", repo.gotToken, repo.calls)
	}
	for range 20 {
		checkSessionItemEnvelope(t, statsRequest(s, "GET", statsPath+"/system", "admin"), 200, "000")
	}
	checkSessionItemEnvelope(t, statsRequest(s, "GET", statsPath, "admin"), 429, "321")
	checkSessionItemEnvelope(t, statsRequest(s, "GET", serviceSchemaPrefix+statsPath, "admin"), 200, "000")
	checkSessionItemEnvelope(t, statsRequest(s, "OPTIONS", statsPath, "admin"), 200, "000")
}

func TestStatsDiscoveryDisabledAndMissingLookup(t *testing.T) {
	disabled, err := NewWithSessions("", nil)
	if err != nil {
		t.Fatal(err)
	}
	repo := &stubSessions{p: store.Principal{UserID: 2, SessionID: 1, Role: "admin"}}
	enabled, err := NewWithSessions("", repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		handler http.Handler
		path    string
	}{{disabled, statsPath}, {disabled, statsPath + "/users"}, {enabled, statsPath + "/unknown"}} {
		checkSessionItemEnvelope(t, statsRequest(tc.handler, "OPTIONS", tc.path, "admin"), 404, "217")
		checkSessionItemEnvelope(t, statsRequest(tc.handler, "GET", serviceSchemaPrefix+tc.path, "admin"), 404, "217")
	}
	w := statsRequest(enabled, "OPTIONS", statsPath, "admin")
	checkSessionItemEnvelope(t, w, 200, "000")
	checkSessionItemEnvelope(t, statsRequest(enabled, "GET", serviceSchemaPrefix+statsPath, "admin"), 401, "167")
	if w.Header().Get("Cursed-Schema-Url") != "" || repo.gotToken != "" {
		t.Fatal("missing discovery lookup did not fail closed")
	}
	w = statsRequest(enabled, "POST", serviceSchemaPrefix+statsPath, "admin")
	checkSessionItemEnvelope(t, w, 405, "226")
	if w.Header().Get("Allow") != "GET" {
		t.Fatalf("bad Allow: %v", w.Header())
	}
}

func TestStatsDiscoveryGlobalRateLimit(t *testing.T) {
	s, err := newServer("", func() time.Time { return time.Unix(1700000000, 0) }, &statsDiscoveryStub{})
	if err != nil {
		t.Fatal(err)
	}
	for range capacity {
		checkSessionItemEnvelope(t, statsRequest(s, "OPTIONS", statsPath, "admin"), 200, "000")
	}
	for method, path := range map[string]string{"OPTIONS": statsPath, "GET": serviceSchemaPrefix + statsPath} {
		w := statsRequest(s, method, path, "admin")
		checkSessionItemEnvelope(t, w, 429, "314")
		if w.Header().Get("Cursed-Schema-Url") != "" {
			t.Fatal("rate-limited discovery advertised a schema")
		}
	}
}
