package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ userReadRepository = store.Store{}

type stubUserRead struct {
	stubSessions
	profiles []store.UserProfile
	readErr  error
	ids      []int64
}

func (s *stubUserRead) GetUserProfiles(_ context.Context, _ store.Principal, ids []int64) ([]store.UserProfile, error) {
	s.ids = ids
	return s.profiles, s.readErr
}

// Exercise the dispatcher with the request state and response wrapper that
// ServeHTTP supplies. Production wiring is intentionally outside this slice.
func dispatchUserRead(s *server, r *http.Request) (*httptest.ResponseRecorder, bool) {
	info := requestInfo{id: "test", start: s.now(), overrides: make(http.Header)}
	r = r.WithContext(context.WithValue(r.Context(), requestKey{}, info))
	w := httptest.NewRecorder()
	writeLimitHeaders(w.Header(), info.start, 299, 0, capacity, refillPerSecond)
	return w, s.serveUserRead(&responseWriter{ResponseWriter: w, info: info, now: s.now}, r)
}

func TestUserReadWire(t *testing.T) {
	owner := store.Principal{UserID: 7, Role: "user"}
	admin := store.Principal{UserID: 11, Role: "admin"}
	profile := store.UserProfile{ID: 7, Name: "Test", Surname: "User", Email: "test@example.invalid", Role: "user", AddedAt: 10, UpdatedAt: 20}
	profileJSON := `{"id":7,"name":"Test","surname":"User","email":"test@example.invalid","role":"user","allow_record":0,"allow_tuya_local":0,"local_connections_allowed":false,"motion_detection_allowed":0,"push":null,"push_metadata":null,"added_at":10,"updated_at":20}`
	var lots []string
	for id := range 101 {
		lots = append(lots, strconv.Itoa(id))
	}
	for _, tc := range []struct {
		name, path, auth, code, data, failure string
		status                                int
		p                                     store.Principal
		ids                                   []int64
		profiles                              []store.UserProfile
		authErr, readErr                      error
	}{
		{name: "me", path: "/me", auth: "Bearer example", code: "000", status: 200, p: owner, ids: []int64{7}, profiles: []store.UserProfile{profile}, data: `{"user":` + profileJSON + `}`},
		{name: "self by ID", path: "/7", auth: "Bearer example", code: "000", status: 200, p: owner, ids: []int64{7}, profiles: []store.UserProfile{profile}, data: `{"user":` + profileJSON + `}`},
		{name: "admin reads another user", path: "/7", auth: "Bearer example", code: "000", status: 200, p: admin, ids: []int64{7}, profiles: []store.UserProfile{profile}, data: `{"user":` + profileJSON + `}`},
		{name: "foreign ID not looked up", path: "/9", auth: "Bearer example", code: "189", status: 403, p: owner, failure: `{"error":"Нет доступа к этому пользователю"}`},
		{name: "missing ID", path: "/9", auth: "Bearer example", code: "215", status: 404, p: admin, ids: []int64{9}, failure: `{"error":"Пользователь не найден","path":{"id":{"error":"object not found","type":"int","value":9}}}`},
		{name: "missing me", path: "/me", auth: "Bearer example", code: "215", status: 404, p: owner, ids: []int64{7}, failure: `{"error":"Пользователь не найден","path":{"id":{"error":"object not found","type":"int","value":7}}}`},
		{name: "bad ID", path: "/bad", auth: "Bearer example", code: "269", status: 422, p: owner, failure: `{"error":"Request validation failed","path":{"id":{"error":"Input should be a valid integer, unable to parse string as an integer","type":"int","actual_type":"string","value":"bad"}}}`},
		{name: "auth precedes ID validation; no query token", path: "/bad?token=example", code: "177", status: 401, failure: `{"error":"Токен отсутствует","headers":{"Authorization":{"error":"token is required","required":true,"type":"string"}}}`},
		{name: "expired", path: "/me", auth: "Bearer example", code: "170", status: 401, authErr: store.ErrTokenExpired, failure: `{"error":"Сессия истекла"}`},
		{name: "wrong UA", path: "/me", auth: "Bearer example", code: "167", status: 401, authErr: store.ErrUserAgentMismatch, failure: `{"error":"User-Agent не совпадает с сессией — сессия удалена"}`},
		{name: "database errors are redacted", path: "/me", auth: "Bearer example", code: "332", status: 500, p: owner, ids: []int64{7}, readErr: errors.New("sensitive"), failure: `{"error":"Internal server error"}`},
		{name: "bulk self deduplicates", path: "/bulk/7,%2007", auth: "Bearer example", code: "000", status: 200, p: owner, ids: []int64{7}, profiles: []store.UserProfile{profile}, data: `{"users":[` + profileJSON + `]}`},
		{name: "bulk checks every ID before fetching", path: "/bulk/7,9", auth: "Bearer example", code: "189", status: 403, p: owner, failure: `{"error":"Нет доступа к этому пользователю"}`},
		{name: "bulk missing sorted with no partial result", path: "/bulk/9,7,2", auth: "Bearer example", code: "215", status: 404, p: admin, ids: []int64{9, 7, 2}, profiles: []store.UserProfile{profile}, failure: `{"error":"Пользователи не найдены","path":{"ids":{"error":"objects not found","value":"2,9"}}}`},
		{name: "bulk malformed", path: "/bulk/9,,2", auth: "Bearer example", code: "269", status: 422, p: admin, failure: `{"error":"Some path parameters are invalid","path":{"ids":{"error":"must be a comma-separated list of integers","type":"string","value":"9,,2"}}}`},
		{name: "bulk cap", path: "/bulk/" + strings.Join(lots, ","), auth: "Bearer example", code: "132", status: 400, p: admin, failure: `{"error":"At most 100 ids per bulk request","path":{"ids":{"error":"too many ids","max_length":100,"actual_length":101}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubUserRead{stubSessions: stubSessions{p: tc.p, authErr: tc.authErr}, profiles: tc.profiles, readErr: tc.readErr}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodGet, "/v1/users"+tc.path, nil)
			r.Header.Set("Authorization", tc.auth)
			r.Header.Set("User-Agent", "Test Agent")
			w, handled := dispatchUserRead(s, r)
			if !handled {
				t.Fatal("dispatcher did not handle user read")
			}
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			assertSessionItemJSON(t, env["error"], tc.failure)
			if !slices.Equal(repo.ids, tc.ids) || tc.auth != "" && (repo.gotToken != "example" || repo.gotUA != "Test Agent") {
				t.Fatalf("unexpected IDs or auth inputs: %v, %q, %q", repo.ids, repo.gotToken, repo.gotUA)
			}
			if tc.status == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("missing Bearer challenge: %v", w.Header())
			}
		})
	}
}

func TestUserReadBudgetAndDispatch(t *testing.T) {
	repo := &stubUserRead{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}, profiles: []store.UserProfile{{ID: 7}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/users", "/v1/users/7/sessions", "/v1/users/7/sessions/1", "/v1/users/me/extra"} {
		if _, handled := dispatchUserRead(s, httptest.NewRequest(http.MethodGet, path, nil)); handled {
			t.Fatalf("user reads should not intercept %s", path)
		}
	}
	request := func(path, ip string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer example")
		r.RemoteAddr = ip
		return r
	}
	const ip = "192.0.2.1:1234"
	paths := []string{"/v1/users/me", "/v1/users/7", "/v1/users/bulk/7"}
	for i := range 59 {
		w, _ := dispatchUserRead(s, request(paths[i%len(paths)], ip))
		checkSessionItemEnvelope(t, w, 200, "000")
		if w.Header().Get("Cursed-Rate-Limit-Limit") != "300" {
			t.Fatalf("unexpected success budget headers: %v", w.Header())
		}
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, request("/v1/users/7/sessions", ip))
	checkSessionItemEnvelope(t, w, 200, "019")
	r := request("/v1/users/me", "192.0.2.1:4321")
	r.Header.Del("Authorization")
	w, _ = dispatchUserRead(s, r)
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Policy") != "60;w=60" || w.Header().Get("Retry-After") != "2" {
		t.Fatalf("unexpected denial budget headers: %v", w.Header())
	}
	w, _ = dispatchUserRead(s, request("/v1/users/me", "192.0.2.2:1234"))
	checkSessionItemEnvelope(t, w, 200, "000")
}
