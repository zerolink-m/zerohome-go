package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ invitationBulkDeleteRepository = store.Store{}

type stubInvitationBulkDelete struct {
	stubInvitationWrite
	calls  [][]int64
	errors map[int64]error
}

func (s *stubInvitationBulkDelete) DeleteInvitations(_ context.Context, p store.Principal, ids []int64) error {
	s.calls = append(s.calls, slices.Clone(ids))
	s.actor = p
	for _, id := range ids {
		if err := s.errors[id]; err != nil {
			return err
		}
	}
	return nil
}

func TestInvitationBulkDeleteWire(t *testing.T) {
	const (
		base   = "/v1/invitations/bulk/"
		full   = `{"invitations":[{"id":8},{"id":7}]}`
		failed = `{"id":99,"error":{"error":"Приглашение не найдено"}}`
	)
	largeIDs := make([]string, 101)
	for i := range largeIDs {
		largeIDs[i] = strconv.Itoa(i + 1)
	}
	for _, tc := range []struct {
		name, path, body, code, data, failure string
		status                                int
		calls                                 [][]int64
		noAuth                                bool
	}{
		{name: "atomic distinct IDs in path order", path: "8,%20008%20,7", code: "009", status: 200, calls: [][]int64{{8, 7}}, data: full},
		{name: "atomic missing rolls back whole batch", path: "8,99,7", code: "215", status: 404, calls: [][]int64{{8, 99, 7}}, failure: `{"error":"Приглашение не найдено"}`},
		{name: "partial all succeeded stays a plain list", path: "8,7?partial_allowed=FaLsE&partial_allowed=on", code: "009", status: 200, calls: [][]int64{{8}, {7}}, data: full},
		{name: "body false overrides query true", path: "8,99?partial_allowed=true", body: `{"data":{},"options":{"partial_allowed":false}}`, code: "215", status: 404, calls: [][]int64{{8, 99}}},
		{name: "body true overrides even invalid query", path: "8,99,7,099?partial_allowed=bad", body: `{"data":{},"options":{"partial_allowed":true}}`, code: "012", status: 200, calls: [][]int64{{8}, {99}, {7}}, data: `{"invitations":{"succeeded":[{"id":8},{"id":7}],"failed":[` + failed + `]}}`},
		{name: "all failed uses first cause and includes failures", path: "99,98?partial_allowed=true", code: "215", status: 404, calls: [][]int64{{99}, {98}}, data: `{"invitations":{"succeeded":[],"failed":[` + failed + `,{"id":98,"error":{"error":"Удалять может только отправитель, получатель или admin"}}]}}`, failure: `{"error":"Приглашение не найдено"}`},
		{name: "out-of-range ID remains numeric in partial failure", path: "8,9223372036854775808,09223372036854775808?partial_allowed=yes", code: "012", status: 200, calls: [][]int64{{8}, {-1}}, data: `{"invitations":{"succeeded":[{"id":8}],"failed":[{"id":9223372036854775808,"error":{"error":"Приглашение не найдено"}}]}}`},
		{name: "unexpected partial result aborts", path: "8,97,7?partial_allowed=yes", code: "332", status: 500, calls: [][]int64{{8}, {97}}},
		{name: "bad IDs", path: "8,-1", code: "269", status: 422},
		{name: "distinct ID limit", path: strings.Join(largeIDs, ","), code: "132", status: 400},
		{name: "invalid options query", path: "8?partial_allowed=maybe", code: "066", status: 400},
		{name: "invalid options body", path: "8", body: `{"data":{},"options":{"partial_allowed":"true"}}`, code: "269", status: 422},
		{name: "token required", path: "8", code: "177", status: 401, noAuth: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := store.Principal{UserID: 7, Role: "user"}
			repo := &stubInvitationBulkDelete{stubInvitationWrite: stubInvitationWrite{stubSessions: stubSessions{p: p}}, errors: map[int64]error{
				99: store.ErrInvitationWriteNotFound, 98: store.ErrInvitationWriteForbidden,
				-1: store.ErrInvitationWriteNotFound, 97: errors.New("database failure"),
			}}
			s, err := newServer("", func() time.Time { return time.Unix(20, 0) }, repo)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodDelete, base+tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			if !tc.noAuth {
				r.Header.Set("Authorization", "Bearer example")
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			assertSessionItemJSON(t, env["data"], tc.data)
			if strings.Contains(tc.data, "9223372036854775808") && !strings.Contains(w.Body.String(), `"id":9223372036854775808`) {
				t.Fatalf("out-of-range ID was not preserved: %s", w.Body)
			}
			if tc.failure != "" {
				assertSessionItemJSON(t, env["error"], tc.failure)
			}
			if !reflect.DeepEqual(repo.calls, tc.calls) || len(repo.calls) > 0 && repo.actor != p {
				t.Fatalf("unexpected calls: %v, actor: %+v", repo.calls, repo.actor)
			}
		})
	}
}

func TestInvitationBulkDeleteRedirectAndSharedWriteBudget(t *testing.T) {
	repo := &stubInvitationBulkDelete{}
	s, err := newServer("", func() time.Time { return time.Unix(20, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		return w
	}
	w := request(http.MethodDelete, "https://example.com/v1/invitations/bulk/8%2C7/?partial_allowed=true")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Cursed-Code") != "055" ||
		w.Header().Get("Location") != "https://example.com/v1/invitations/bulk/8%2C7?partial_allowed=true" || w.Body.Len() != 0 {
		t.Fatalf("unexpected redirect: %d %v %s", w.Code, w.Header(), w.Body)
	}
	for range 10 {
		checkSessionItemEnvelope(t, request(http.MethodDelete, "/v1/invitations/bulk/8,7"), 401, "177")
		checkSessionItemEnvelope(t, request(http.MethodPost, "/v1/invitations/8/accept"), 401, "177")
	}
	w = request(http.MethodDelete, "/v1/invitations/bulk/8,7")
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "20" || w.Header().Get("Retry-After") == "" {
		t.Fatalf("unexpected limit headers: %v", w.Header())
	}
}
