package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ invitationReadRepository = store.Store{}

type stubInvitationRead struct {
	stubSessions
	rows              []store.Invitation
	total             int
	err               error
	q                 store.RuntimeQuery
	pending           bool
	ids               []int64
	listed, retrieved int
}

func (s *stubInvitationRead) ListInvitations(_ context.Context, _ store.Principal, q store.RuntimeQuery, pending bool) ([]store.Invitation, int, error) {
	s.listed++
	s.q, s.pending = q, pending
	return s.rows, s.total, s.err
}

func (s *stubInvitationRead) GetInvitations(_ context.Context, _ store.Principal, ids []int64) ([]store.Invitation, error) {
	s.retrieved++
	s.ids = ids
	return s.rows, s.err
}

func invitationRequest(s *server, path, auth string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodGet, "http://test/v1/invitations"+path, nil)
	if auth != "" {
		r.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func newInvitationTestServer(t *testing.T) (*server, *stubInvitationRead) {
	t.Helper()
	repo := &stubInvitationRead{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
	s, err := newServer("", func() time.Time { return time.Unix(1_700_000_000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	return s, repo
}

func TestInvitationReadViews(t *testing.T) {
	s, repo := newInvitationTestServer(t)
	const auth = "Bearer view"
	repo.rows = []store.Invitation{{ID: 2, DeviceType: "connections", DeviceID: 6, Email: "example@example.test", InvitedBy: 8, Status: "pending", AddedAt: 123}}
	repo.total = 3
	w := invitationRequest(s, "?sort_by=status,id&search=%27a,b%27,pending&search_column=email,status&limit=2&offset=1", auth)
	data := checkSessionItemEnvelope(t, w, 200, "000")["data"].(map[string]any)
	assertSessionItemJSON(t, data["invitations"], `[{"id":2,"device_type":"connections","device_id":6,"email":"example@example.test","invited_by":8,"status":"pending","added_at":123,"updated_at":null}]`)
	assertSessionItemJSON(t, data["settings"], `{"total":3,"limit":2,"offset":1,"sort_by":"status,id","order":"asc","search":"'a,b',pending","search_column":"email,status","search_method":"include,include","filter":null}`)
	if repo.pending || len(repo.q.Sort) != 2 || repo.q.Sort[1].Field != "id" || repo.q.Sort[1].Desc || w.Header().Get("Cache-Control") != "no-store, no-cache, must-revalidate, max-age=0" || w.Header().Get("Pragma") != "no-cache" || w.Header().Get("Expires") != "0" {
		t.Fatalf("list query/cache: %#v %q", repo.q, w.Header().Get("Cache-Control"))
	}
	for _, tc := range []struct {
		path, sort, order string
		desc              bool
	}{
		{"/pending", "id", "desc", true},
		{"/pending?order=ASC", "id", "asc", false},
		{"/pending?sort_by=added_at", "added_at", "asc", false},
	} {
		w = invitationRequest(s, tc.path, auth)
		data = checkSessionItemEnvelope(t, w, 200, "000")["data"].(map[string]any)
		settings := data["settings"].(map[string]any)
		if !repo.pending || len(repo.q.Sort) != 1 || repo.q.Sort[0].Field != tc.sort || repo.q.Sort[0].Desc != tc.desc || settings["sort_by"] != tc.sort || settings["order"] != tc.order {
			t.Errorf("pending %s: %#v %#v", tc.path, repo.q.Sort, settings)
		}
	}
	w = invitationRequest(s, "/2", auth)
	data = checkSessionItemEnvelope(t, w, 200, "000")["data"].(map[string]any)
	if repo.gotToken != "view" || len(data) != 1 || data["invitation"].(map[string]any)["id"] != float64(2) {
		t.Fatalf("single envelope: %v", data)
	}
	repo.rows = append(repo.rows, store.Invitation{ID: 1})
	w = invitationRequest(s, "/bulk/2,%20002%20,1?partial_allowed=true", auth)
	data = checkSessionItemEnvelope(t, w, 200, "000")["data"].(map[string]any)
	if len(data) != 1 || len(data["invitations"].([]any)) != 2 || !slices.Equal(repo.ids, []int64{2, 1}) {
		t.Fatalf("bulk envelope and IDs: %v, %v", data, repo.ids)
	}
	repo.rows = nil
	w = invitationRequest(s, "?offset=10", auth)
	data = checkSessionItemEnvelope(t, w, 200, "019")["data"].(map[string]any)
	assertSessionItemJSON(t, data["invitations"], `[]`)
	if data["settings"].(map[string]any)["total"] != float64(3) {
		t.Fatalf("empty page lost total: %v", data)
	}
	w = invitationRequest(s, "/pending/?limit=2", auth)
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "http://test/v1/invitations/pending?limit=2" || w.Body.Len() != 0 {
		t.Fatalf("redirect status/location/body: %d %q %q", w.Code, w.Header().Get("Location"), w.Body.String())
	}
}

func TestInvitationReadErrors(t *testing.T) {
	s, repo := newInvitationTestServer(t)
	const auth = "Bearer view"
	for _, tc := range []struct {
		path, auth, code string
		status           int
	}{
		{"", "", "177", 401},
		{"?filter=unsupported", "", "153", 400},
		{"/pending?expand=recipient", auth, "351", 501},
		{"?sort_by=recipient_id", auth, "125", 400},
		{"?search=x&search_column=responded_at", auth, "127", 400},
		{"/no-id", "", "177", 401},
		{"/no-id", auth, "269", 422},
		{"/bulk/1,,2", auth, "269", 422},
		{"/bulk/1,-2", auth, "269", 422},
		{"/bulk/1,999999999999999999999", auth, "215", 404},
	} {
		env := checkSessionItemEnvelope(t, invitationRequest(s, tc.path, tc.auth), tc.status, tc.code)
		if tc.path == "/no-id" && tc.auth != "" {
			path := env["error"].(map[string]any)["path"].(map[string]any)
			if _, ok := path["id"]; !ok {
				t.Errorf("wrong error path: %v", path)
			}
		}
	}
	for _, tc := range []struct {
		err          error
		status       int
		code, detail string
	}{
		{store.ErrInvitationNotFound, 404, "215", "Приглашение не найдено"},
		{store.ErrUserNotFound, 404, "215", "Пользователь не найден"},
	} {
		repo.err = tc.err
		env := checkSessionItemEnvelope(t, invitationRequest(s, "/bulk/1,2", auth), tc.status, tc.code)
		if got := env["error"].(map[string]any)["error"]; got != tc.detail {
			t.Errorf("error detail: %v", got)
		}
		assertSessionItemJSON(t, env["data"], `{}`)
	}
	repo.err = store.InvitationSearchIntegerError("bad")
	env := checkSessionItemEnvelope(t, invitationRequest(s, "?search=bad&search_column=added_at&search_method=equals", auth), 400, "066")
	assertSessionItemJSON(t, env["error"].(map[string]any)["query"], `{"search":{"error":"must be an integer for this column","type":"int","value":"bad"}}`)
	repo.err = nil
	repo.rows = []store.Invitation{{ID: 1}}
	checkSessionItemEnvelope(t, invitationRequest(s, "/bulk/1,2", auth), 404, "215")
	ids := make([]string, store.MaxInvitationBulk+1)
	for i := range ids {
		ids[i] = strconv.Itoa(i + 1)
	}
	checkSessionItemEnvelope(t, invitationRequest(s, "/bulk/"+strings.Join(ids, ","), auth), 400, "132")
	repo.rows = make([]store.Invitation, store.MaxInvitationBulk)
	for i := range repo.rows {
		repo.rows[i].ID = int64(i + 1)
	}
	checkSessionItemEnvelope(t, invitationRequest(s, "/bulk/"+strings.Join(ids[:store.MaxInvitationBulk], ",")+",01", auth), 200, "000")
}

func TestInvitationReadSharedBudget(t *testing.T) {
	s, repo := newInvitationTestServer(t)
	repo.rows = []store.Invitation{{ID: 1}}
	paths := []string{"", "/pending", "/1", "/bulk/1"}
	for i := 0; i < 60; i++ {
		checkSessionItemEnvelope(t, invitationRequest(s, paths[i%len(paths)], "Bearer view"), 200, "000")
	}
	for _, path := range paths {
		w := invitationRequest(s, path, "Bearer view")
		checkSessionItemEnvelope(t, w, 429, "321")
		if w.Header().Get("Cursed-Rate-Limit-Limit") != "60" || w.Header().Get("Retry-After") == "" {
			t.Errorf("missing rate headers: %v", w.Header())
		}
	}
	if repo.listed != 30 || repo.retrieved != 30 {
		t.Fatalf("unexpected calls to repository: %d list, %d retrieve", repo.listed, repo.retrieved)
	}
}
