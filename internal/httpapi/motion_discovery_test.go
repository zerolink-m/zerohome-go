package httpapi

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type motionDiscoveryStub struct {
	stubMotionReads
	checks int
}

func (s *motionDiscoveryStub) AuthenticateDiscovery(_ context.Context, token, _ string, _ time.Time) (store.Principal, error) {
	switch token {
	case "valid":
		return store.Principal{SessionID: 1, UserID: 2, Role: "user"}, nil
	case "expired":
		return store.Principal{}, store.ErrTokenExpired
	default:
		return store.Principal{}, store.ErrTokenInvalid
	}
}

func (s *motionDiscoveryStub) CheckMotionDiscovery(_ context.Context, p store.Principal, id int64, detail bool) error {
	s.checks++
	if p.UserID == 2 && p.SessionID == 1 && (detail && id == 10 || !detail && id == 3) {
		return nil
	}
	if id == 12 {
		return store.ErrMotionEventNotFound
	}
	return store.ErrForbidden
}

func TestMotionDiscovery(t *testing.T) {
	repo := &motionDiscoveryStub{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ path, template, field string }{
		{"/v1/cams/3/motion_events", "/v1/cams/{cam_id}/motion_events", "cam_id"},
		{"/v1/motion_events/10", "/v1/motion_events/{event_id}", "event_id"},
	} {
		url := serviceSchemaPrefix + tc.path
		w, body := discoveryRequest(t, s, "OPTIONS", tc.path+"?search=private-value", "Bearer valid")
		h := w.Header()
		if w.Code != 200 || h.Get("Allow") != "GET, OPTIONS" || h.Get("Cursed-Auth") != "bearer" || h.Get("Cursed-Schema-Url") != url || h.Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "private-value") {
			t.Fatalf("OPTIONS: %v %s", h, w.Body)
		}
		assertSessionItemJSON(t, body.Data["endpoint"].(object)["methods"], `["GET","OPTIONS"]`)
		w, body = discoveryRequest(t, s, "GET", url+"?filter=private-value", "Bearer valid")
		if w.Code != 200 || body.Code != "000" || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("schema: %v %s", w.Header(), w.Body)
		}
		for _, forbidden := range []string{"private-value", "20_car.jpg", "test-secret", "photo_key", "photo_state", `"DELETE"`, `"POST"`} {
			if strings.Contains(w.Body.String(), forbidden) {
				t.Fatalf("schema leaked %q", forbidden)
			}
		}
		schema := body.Data["schema"].(object)
		methods := schema["methods"].(object)
		if schema["path_template"] != tc.template || len(methods) != 1 {
			t.Fatalf("unexpected schema: %v", schema)
		}
		assertSessionItemJSON(t, schema["path_parameters"], `{"`+tc.field+`":{"required":true,"type":"integer"}}`)
		get := methods["GET"].(object)
		results := get["responses"].(object)["200"].([]any)
		data := results[0].(object)["body_schema"].(object)["properties"].(object)["data"].(object)["properties"].(object)
		var event object
		if tc.field == "cam_id" {
			query := get["query"].(object)
			assertSessionItemJSON(t, query["limit"], `{"required":false,"schema":{"type":"integer","minimum":1,"maximum":200,"default":50}}`)
			if len(query) != 7 || query["filter"] != nil || query["expand"] != nil || len(results) != 2 || results[1].(object)["code"] != "019" || data["settings"] == nil || h.Get("Cursed-Paging-Max-Limit") != "200" || h.Get("Cursed-Search") != "on" || h.Get("Cursed-Paging") != "on" || strings.Contains(h.Get("Cursed-Supported-Functions"), "filter") {
				t.Fatalf("unexpected list contract: %v %v", h, get)
			}
			event = data["motion_events"].(object)["items"].(object)
		} else {
			if get["query"] != nil || len(results) != 1 || len(data) != 1 || h.Get("Cursed-Supported-Functions") != "none" || h.Get("Cursed-Paging") != "off" || h.Get("Cursed-Search") != "off" {
				t.Fatalf("unexpected detail contract: %v %v", h, get)
			}
			event = data["motion_event"].(object)
		}
		props := event["properties"].(object)
		if len(props) != 13 || props["photo_filename"] == nil || len(event["required"].([]any)) != 13 {
			t.Fatalf("bad event fields: %v", event)
		}
		assertSessionItemJSON(t, props["license_plate"], `{"type":["string","null"]}`)
		assertSessionItemJSON(t, props["bbox_x"], `{"type":["integer","null"]}`)
		w, body = discoveryRequest(t, s, "POST", url, "Bearer valid")
		if w.Code != 405 || body.Code != "226" || w.Header().Get("Allow") != "GET" || len(body.Data) != 0 {
			t.Fatalf("unsupported schema method: %v %s", w.Header(), w.Body)
		}
	}
	if repo.checks != 4 || repo.gotToken != "" || repo.single || repo.list {
		t.Fatalf("unexpected auth or repository calls: %+v", repo)
	}
}

func TestMotionDiscoveryVisibility(t *testing.T) {
	repo := &motionDiscoveryStub{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ path, auth, code string }{
		{"/v1/motion_events/10", "", "177"},
		{"/v1/motion_events/10", "Bearer invalid", "167"},
		{"/v1/cams/3/motion_events", "Bearer expired", "170"},
		{"/v1/motion_events/11", "Bearer valid", "215"},
		{"/v1/motion_events/12", "Bearer valid", "215"},
		{"/v1/cams/4/motion_events", "Bearer valid", "215"},
		{"/v1/cams/bad/motion_events", "Bearer valid", "215"},
	} {
		w, body := discoveryRequest(t, s, "OPTIONS", tc.path, tc.auth)
		if w.Code != 200 || w.Header().Get("Allow") != "OPTIONS" || w.Header().Get("Cursed-Schema-Url") != "" || w.Header().Get("Cursed-Supported-Functions") != "none" {
			t.Fatalf("exposed protected metadata: %v %s", w.Header(), w.Body)
		}
		assertSessionItemJSON(t, body.Data["endpoint"].(object)["methods"], `["OPTIONS"]`)
		w, body = discoveryRequest(t, s, "GET", serviceSchemaPrefix+tc.path, tc.auth)
		if body.Code != tc.code || len(body.Data) != 0 || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("unexpected schema denial: %v %s", w.Header(), w.Body)
		}
	}
	if repo.checks != 6 || repo.gotToken != "" || repo.single || repo.list {
		t.Fatalf("unexpected calls: %+v", repo)
	}
}

func TestMotionDiscoveryDisabled(t *testing.T) {
	for _, repo := range []SessionRepository{nil, &stubSessions{}, &motionDiscoveryStub{}} {
		s, err := newServer("", time.Now, repo)
		if err != nil {
			t.Fatal(err)
		}
		paths := []string{"/v1/motion_events", "/v1/motion_events/10/photo", "/v1/cams/3/motion/start", "/v1/cams/3/motion/status", "/v1/motion_events/10%2Fphoto", "/v1/cams/3/motion_events/"}
		if _, ok := repo.(motionReadRepository); !ok {
			paths = append(paths, "/v1/cams/3/motion_events", "/v1/motion_events/10")
		}
		for _, path := range paths {
			for method, target := range map[string]string{"OPTIONS": path, "GET": serviceSchemaPrefix + path} {
				w, body := discoveryRequest(t, s, method, target, "Bearer valid")
				if w.Code != 404 || body.Code != "217" || len(body.Data) != 0 || w.Header().Get("Cursed-Schema-Url") != "" {
					t.Fatalf("%s %s: %v %s", method, target, w.Header(), w.Body)
				}
			}
		}
	}
	repo := &stubMotionReads{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	_, body := discoveryRequest(t, s, "GET", serviceSchemaPrefix+"/v1/motion_events/10", "Bearer valid")
	if body.Code != "167" || repo.gotToken != "" || repo.single {
		t.Fatalf("missing discovery auth failed open: %v", body)
	}
}
