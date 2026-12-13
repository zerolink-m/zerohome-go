package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ userPatchRepository = store.Store{}

type stubUserPatch struct {
	stubSessions
	patches []store.UserPatch
	partial bool
	results []store.UserPatchResult
}

func (s *stubUserPatch) PatchUserProfiles(_ context.Context, _ store.Principal, patches []store.UserPatch, partial bool, _ time.Time) ([]store.UserPatchResult, error) {
	s.patches, s.partial = patches, partial
	return s.results, nil
}

func dispatchUserPatch(s *server, r *http.Request) (*httptest.ResponseRecorder, bool) {
	info := requestInfo{id: "test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	return w, s.serveUserPatch(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func patchRequest(path, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPatch, "/v1/users"+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer example")
	return r
}

func TestUserPatchWire(t *testing.T) {
	for _, tc := range []struct {
		name, path, body, code, failure string
		status                          int
		asUser                          bool
		ids                             []int64
		partial                         bool
		results                         []store.UserPatchResult
	}{
		{name: "single no-op", path: "/7", body: `{"data":{"user":{}}}`, code: "007", status: 200, ids: []int64{7}, results: []store.UserPatchResult{{}}},
		{name: "single edit", path: "/7", body: `{"data":{"user":{"email":"Person <A@EXAMPLE.COM>","push":null,"push_metadata":null}},"options":{"partial_allowed":true}}`, code: "002", status: 200, ids: []int64{7}, results: []store.UserPatchResult{{Changed: true}}},
		{name: "single missing", path: "/7", body: `{"data":{"user":{}}}`, code: "215", status: 404, ids: []int64{7}, results: []store.UserPatchResult{{Err: store.ErrUserNotFound}}, failure: `{"error":"Пользователь не найден","path":{"id":{"error":"object not found","type":"int","value":7}}}`},
		{name: "single foreign", path: "/8", body: `{"data":{"user":{}}}`, asUser: true, code: "189", status: 403, failure: `{"error":"Нет доступа к этому пользователю"}`},
		{name: "null disallowed before target check", path: "/8", body: `{"data":{"user":{"password":null,"role":null}}}`, asUser: true, code: "269", status: 422, failure: `{"error":"Some fields are invalid","fields":{"password":{"error":"Value error, null is not allowed for this field"},"role":{"error":"Value error, null is not allowed for this field","value":null}}}`},
		{name: "bulk complete no-op is still edited", path: "/bulk/7,07,8", body: `{"data":{"users":[{},{}]}}`, code: "002", status: 200, ids: []int64{7, 8}, results: []store.UserPatchResult{{}, {}}},
		{name: "bulk length after dedup", path: "/bulk/7,07", body: `{"data":{"users":[{},{}]}}`, code: "269", status: 422, failure: `{"error":"Количество объектов users должно совпадать с количеством ids","path":{"ids":{"error":"length mismatch","expected_length":1,"actual_length":2},"users":{"error":"length mismatch","expected_length":1,"actual_length":2}}}`},
		{name: "bulk model error directly on item", path: "/bulk/7", body: `{"data":{"users":[{"push":"telegram"}]}}`, code: "269", status: 422, failure: `{"error":"Some fields are invalid","fields":{"users":{"error":"invalid item at index 0","type":"array","items":{"index":0,"fields":{"error":"Value error, Для push=telegram требуется push_metadata.telegram"}}}}}`},
		{name: "partial skips invalid using path ID", path: "/bulk/7,8?partial_allowed=false", body: `{"data":{"users":[null,{}]},"options":{"partial_allowed":true}}`, code: "004", status: 200, partial: true, ids: []int64{8}, results: []store.UserPatchResult{{Profile: store.UserProfile{ID: 8}}}},
		{name: "all failed common runtime cause", path: "/bulk/7,8?partial_allowed=on", body: `{"data":{"users":[{},{}]}}`, code: "215", status: 404, partial: true, ids: []int64{7, 8}, results: []store.UserPatchResult{{Err: store.ErrUserNotFound}, {Err: store.ErrUserNotFound}}, failure: `{"error":"Пользователь не найден"}`},
		{name: "all failed mixed causes use first detail", path: "/bulk/7,8?partial_allowed=on", body: `{"data":{"users":[{},false]}}`, code: "269", status: 422, partial: true, ids: []int64{7}, results: []store.UserPatchResult{{Err: store.ErrUserNotFound}}, failure: `{"error":"Пользователь не найден"}`},
		{name: "all failed invalid", path: "/bulk/7?partial_allowed=yes", body: `{"data":{"users":[null]}}`, code: "269", status: 422, failure: `{"error":"Validation error"}`},
		{name: "atomic email conflict does not emit success data", path: "/bulk/7,8", body: `{"data":{"users":[{}, {"email":"A@EXAMPLE.COM"}]}}`, code: "115", status: 400, ids: []int64{7, 8}, results: []store.UserPatchResult{{}, {Err: store.ErrEmailTaken}}, failure: `{"error":"Email уже занят","fields":{"email":{"error":"already taken","type":"string","value":"a@example.com"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			role := "admin"
			if tc.asUser {
				role = "user"
			}
			repo := &stubUserPatch{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: role}}, results: tc.results}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w, handled := dispatchUserPatch(s, patchRequest(tc.path, tc.body))
			if !handled {
				t.Fatal("not handled")
			}
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["error"], tc.failure)
			var ids []int64
			for _, patch := range repo.patches {
				ids = append(ids, patch.ID)
			}
			if !slices.Equal(ids, tc.ids) || tc.partial != repo.partial {
				t.Fatalf("got ids %v and partial=%v", ids, repo.partial)
			}
			if tc.name == "single edit" && (!repo.patches[0].PushSet || repo.patches[0].Push != nil || *repo.patches[0].Email != "a@example.com") {
				t.Fatalf("unexpected patch: %#v", repo.patches[0])
			}
			if tc.name == "partial skips invalid using path ID" {
				failed := env["data"].(object)["users"].(object)["failed"]
				assertSessionItemJSON(t, failed, `[{"id":7,"error":{"error":"Validation error","fields":{"data":{"error":"type mismatch","type":"object","actual_type":"null","value":null}}}}]`)
			}
			if tc.name == "atomic email conflict does not emit success data" {
				assertSessionItemJSON(t, env["data"], `{}`)
			}
		})
	}
}

func TestUserPatchWarningRoutingAndSecrets(t *testing.T) {
	const warning = "Fields ignored (admin only): role, allow_record"
	repo := &stubUserPatch{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}, results: []store.UserPatchResult{{Ignored: []string{"role", "allow_record"}}}}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	w, _ := dispatchUserPatch(s, patchRequest("/7", `{"data":{"user":{"role":"admin","allow_record":null}}}`))
	env := checkSessionItemEnvelope(t, w, 200, "007")
	assertSessionItemJSON(t, env["metadata"].(object)["warnings"], `["`+warning+`"]`)
	token := strings.Repeat("secret-bot-token", 20)
	password := strings.Repeat("secret-password", 20)
	w, _ = dispatchUserPatch(s, patchRequest("/7", `{"data":{"user":{"password":"`+password+`","push":"telegram","push_metadata":{"telegram":{"telegram_id":1,"bot_token":"`+token+`"}}}}}`))
	checkSessionItemEnvelope(t, w, 422, "269")
	if strings.Contains(w.Body.String(), "secret-") {
		t.Fatal("credential reflected by validation")
	}
	w, handled := dispatchUserPatch(s, patchRequest("/7/?k=v", ""))
	if !handled || w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "http://example.com/v1/users/7?k=v" {
		t.Fatalf("unexpected redirect: %d %#v", w.Code, w.Header())
	}
	for _, path := range []string{"", "/", "/7/sessions/1", "/bulk/7/extra"} {
		if _, handled := dispatchUserPatch(s, patchRequest(path, "")); handled {
			t.Fatalf("intercepted %q", path)
		}
	}
}
