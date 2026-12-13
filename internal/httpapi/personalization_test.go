package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type stubPersonalization struct {
	stubSessions
	action string
	actor  store.Principal
	args   []any
	create bool
	err    error
}

func (s *stubPersonalization) record(action string, actor store.Principal, args ...any) error {
	s.action, s.actor, s.args = action, actor, args
	return s.err
}

func (s *stubPersonalization) ListFavorites(_ context.Context, p store.Principal) ([]store.Favorite, error) {
	return []store.Favorite{}, s.record("list", p)
}

func (s *stubPersonalization) AddFavorite(_ context.Context, p store.Principal, kind string, id, now int64) (store.Favorite, bool, error) {
	return store.Favorite{ID: 8, DeviceType: kind, DeviceID: id, Position: 1, AddedAt: now}, s.create, s.record("add", p, kind, id, now)
}

func (s *stubPersonalization) OrderFavorites(_ context.Context, p store.Principal, ids []int64) ([]store.Favorite, error) {
	return []store.Favorite{{ID: 8, DeviceType: "cams", DeviceID: 3, Position: 1, AddedAt: 123}}, s.record("order", p, ids)
}

func (s *stubPersonalization) DeleteFavorite(_ context.Context, p store.Principal, id int64) error {
	return s.record("delete", p, id)
}

func (s *stubPersonalization) GetTileLayout(_ context.Context, p store.Principal) (store.TileLayout, error) {
	return store.TileLayout{Home: []string{}, Cams: []string{"cam:3"}, Switches: []string{}, Connections: []string{}}, s.record("get layout", p)
}

func (s *stubPersonalization) PutTileLayout(_ context.Context, p store.Principal, area string, tiles []string) error {
	return s.record("put layout", p, area, tiles)
}

func TestPersonalizationRoutes(t *testing.T) {
	const (
		favorite = `{"data":{"favorite":{"device_type":"cams","device_id":3}}}`
		order    = `{"data":{"favorite_order":{"ids":[8,7]}}}`
		tiles    = `{"data":{"tile_layout":{"tiles":["cam:3"]}}}`
		favJSON  = `{"added_at":123,"device_id":3,"device_type":"cams","id":8,"position":1}`
	)
	for _, tc := range []struct {
		name, method, path, body, code, action, data string
		status                                       int
		args                                         []any
		created                                      bool
		err                                          error
	}{
		{name: "empty favorites", method: "GET", path: "/v1/favorites", code: "000", action: "list", data: `{"favorites":[]}`, status: 200},
		{name: "new favorite", method: "POST", path: "/v1/favorites", body: favorite, code: "039", action: "add", data: `{"favorite":` + favJSON + `}`, status: 201, args: []any{"cams", int64(3), int64(123)}, created: true},
		{name: "idempotent favorite", method: "POST", path: "/v1/favorites", body: favorite, code: "000", action: "add", data: `{"favorite":` + favJSON + `}`, status: 200, args: []any{"cams", int64(3), int64(123)}},
		{name: "unavailable device", method: "POST", path: "/v1/favorites", body: favorite, code: "215", action: "add", status: 404, args: []any{"cams", int64(3), int64(123)}, err: store.ErrFavoriteDeviceUnavailable},
		{name: "order favorites", method: "PUT", path: "/v1/favorites/order", body: order, code: "002", action: "order", data: `{"favorites":[` + favJSON + `]}`, status: 200, args: []any{[]int64{8, 7}}},
		{name: "unavailable favorite", method: "PUT", path: "/v1/favorites/order", body: order, code: "215", action: "order", status: 404, args: []any{[]int64{8, 7}}, err: store.ErrFavoriteOrderUnavailable},
		{name: "delete favorite", method: "DELETE", path: "/v1/favorites/8", code: "009", action: "delete", data: `{"favorite":{"id":8}}`, status: 200, args: []any{int64(8)}},
		{name: "missing favorite", method: "DELETE", path: "/v1/favorites/9", code: "215", action: "delete", status: 404, args: []any{int64(9)}, err: store.ErrFavoriteNotFound},
		{name: "invalid favorite path", method: "DELETE", path: "/v1/favorites/order", code: "269", status: 422},
		{name: "get layout", method: "GET", path: "/v1/tile-layout", code: "000", action: "get layout", data: `{"tile_layout":{"cams":["cam:3"],"connections":[],"home":[],"switches":[]}}`, status: 200},
		{name: "put layout", method: "PUT", path: "/v1/tile-layout/cams", body: tiles, code: "002", action: "put layout", data: `{"tile_layout":{"area":"cams","tiles":["cam:3"]}}`, status: 200, args: []any{"cams", []string{"cam:3"}}},
		{name: "reset layout", method: "PUT", path: "/v1/tile-layout/home", body: `{"data":{"tile_layout":{"tiles":[]}}}`, code: "002", action: "put layout", data: `{"tile_layout":{"area":"home","tiles":[]}}`, status: 200, args: []any{"home", []string{}}},
		{name: "unavailable tile", method: "PUT", path: "/v1/tile-layout/cams", body: tiles, code: "269", action: "put layout", status: 422, args: []any{"cams", []string{"cam:3"}}, err: store.ErrTileUnavailable},
		{name: "invalid area", method: "PUT", path: "/v1/tile-layout/cam", body: tiles, code: "269", status: 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			repo := &stubPersonalization{stubSessions: stubSessions{p: p}, create: tc.created, err: tc.err}
			h, err := newServer("", func() time.Time { return time.Unix(123, 0) }, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := personalizationRequest(h, tc.method, tc.path, tc.body, true)
			var envelope struct {
				Code string
				Data json.RawMessage
			}
			if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || envelope.Code != tc.code || repo.action != tc.action || !reflect.DeepEqual(repo.args, tc.args) {
				t.Fatalf("got %d %s, repository %q %v", w.Code, w.Body, repo.action, repo.args)
			}
			if tc.action != "" && repo.actor.UserID != p.UserID || w.Header().Get("Cache-Control") != "no-store, no-cache, must-revalidate, max-age=0" || w.Header().Get("Pragma") != "no-cache" || w.Header().Get("Expires") != "0" {
				t.Fatalf("wrong scope or cache policy: %+v %v", repo.actor, w.Header())
			}
			if tc.data != "" {
				var got, want any
				if json.Unmarshal(envelope.Data, &got) != nil || json.Unmarshal([]byte(tc.data), &want) != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("data %s, want %s", envelope.Data, tc.data)
				}
			}
		})
	}
}

func TestPersonalizationValidation(t *testing.T) {
	for _, tc := range []struct{ method, path, body, field string }{
		{"POST", "/v1/favorites", `{"data":{}}`, "favorite"},
		{"POST", "/v1/favorites", `{"data":{"favorite":{"device_type":"connections","device_id":4}}}`, "device_type"},
		{"POST", "/v1/favorites", `{"data":{"favorite":{"device_type":"cams","device_id":4,"user_id":7}}}`, "user_id"},
		{"POST", "/v1/favorites", `{"data":{"favorite":{"device_type":"cams","device_id":true}}}`, "device_id"},
		{"POST", "/v1/favorites", `{"data":{"favorite":{"device_type":"cams","device_id":4.0}}}`, "device_id"},
		{"POST", "/v1/favorites", `{"data":{"favorite":{"device_type":"cams","device_id":"4"}}}`, "device_id"},
		{"POST", "/v1/favorites", `{"data":{"favorite":{"device_type":"cams","device_id":2147483648}}}`, "device_id"},
		{"PUT", "/v1/favorites/order", `{"data":{"favorite_order":{"ids":[4,4]}}}`, "ids"},
		{"PUT", "/v1/favorites/order", `{"data":{"favorite_order":{"ids":[4,null]}}}`, "ids"},
		{"PUT", "/v1/favorites/order", `{"data":{"favorite_order":{"ids":[` + strings.Repeat("1,", store.MaxPersonalizationItems) + `1]}}}`, "ids"},
		{"PUT", "/v1/tile-layout/cams", `{"data":{"tile_layout":{"tiles":["cam:4","cam:4"]}}}`, "tiles"},
		{"PUT", "/v1/tile-layout/cams", `{"data":{"tile_layout":{"tiles":[""]}}}`, "tiles"},
		{"PUT", "/v1/tile-layout/cams", `{"data":{"tile_layout":{"tiles":["` + strings.Repeat("é", 33) + `"]}}}`, "tiles"},
		{"PUT", "/v1/tile-layout/cams", `{"data":{"tile_layout":{"tiles":null}}}`, "tiles"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			repo := &stubPersonalization{stubSessions: stubSessions{p: store.Principal{UserID: 7}}}
			h, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := personalizationRequest(h, tc.method, tc.path, tc.body, true)
			var envelope struct {
				Code  string
				Error struct{ Fields map[string]any }
			}
			if json.Unmarshal(w.Body.Bytes(), &envelope) != nil || w.Code != 422 || envelope.Code != "269" || envelope.Error.Fields[tc.field] == nil || repo.action != "" {
				t.Fatalf("got %d %s, called %q", w.Code, w.Body, repo.action)
			}
		})
	}
}

func TestPersonalizationAuthAndRateLimits(t *testing.T) {
	repo := &stubPersonalization{stubSessions: stubSessions{p: store.Principal{UserID: 7}}}
	h, err := newServer("", func() time.Time { return time.Unix(123, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	if w := personalizationRequest(h, "GET", "/v1/favorites?token=query", "", false); w.Code != 401 || repo.action != "" {
		t.Fatalf("query token accessed favorites: %d %s", w.Code, w.Body)
	}
	for i := range 60 {
		path := "/v1/favorites"
		if i%2 == 0 {
			path = "/v1/tile-layout"
		}
		w := personalizationRequest(h, "GET", path, "", true)
		if i < 59 && w.Code != 200 || i == 59 && (w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"321"`) || w.Header().Get("Retry-After") == "") {
			t.Fatalf("read rate limit at %d: %d %s", i, w.Code, w.Body)
		}
	}
	for i := range 31 {
		w := personalizationRequest(h, "DELETE", "/v1/favorites/8", "", true)
		if i < 30 && w.Code != 200 || i == 30 && (w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"321"`)) {
			t.Fatalf("write rate limit at %d: %d %s", i, w.Code, w.Body)
		}
	}
}

func TestPersonalizationRouteMatching(t *testing.T) {
	repo := &stubPersonalization{}
	h, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	w := personalizationRequest(h, "PUT", "/v1/tile-layout/home/?partial_allowed=1", "", false)
	if w.Code != 307 || w.Header().Get("Location") != "http://example.com/v1/tile-layout/home?partial_allowed=1" || w.Body.Len() != 0 {
		t.Fatalf("expected slash redirect before body parsing: %d %v %s", w.Code, w.Header(), w.Body)
	}
	w = personalizationRequest(h, "PATCH", "/v1/favorites", "", false)
	if w.Code != 405 || w.Header().Get("Allow") != "GET, OPTIONS" || repo.action != "" {
		t.Fatalf("wrong 405 response: %d %v %s", w.Code, w.Header(), w.Body)
	}
}

func personalizationRequest(h *server, method, path, body string, auth bool) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if auth {
		r.Header.Set("Authorization", "Bearer example")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}
