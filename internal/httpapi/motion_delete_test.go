package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ motionEventDeleteRepository = store.Store{}

type stubMotionDelete struct {
	stubSessions
	calls int
	err   error
}

func (s *stubMotionDelete) DeleteMotionEvent(ctx context.Context, p store.Principal, id int64, token, ua string) error {
	s.calls++
	if _, ok := ctx.Deadline(); !ok || p != s.p || id != 5000000000 || token != s.gotToken || ua != s.gotUA {
		return errors.New("unexpected scope")
	}
	return s.err
}

func TestMotionEventDelete(t *testing.T) {
	const path = "/v1/motion_events/"
	for _, tc := range []struct {
		name, raw, role, token, code string
		status, calls                int
		err                          error
	}{
		{"owner", "5000000000", "user", "opaque", "009", 200, 1, nil},
		{"admin", "5000000000", "admin", "opaque", "009", 200, 1, nil},
		{"missing bearer", "5000000000?token=opaque", "user", "", "177", 401, 0, nil},
		{"invalid role", "5000000000", "guest", "opaque", "167", 401, 0, nil},
		{"invalid id", "5.0", "user", "opaque", "269", 422, 0, nil},
		{"overflow", "9223372036854775808", "user", "opaque", "269", 422, 0, nil},
		{"revoked", "5000000000", "user", "opaque", "167", 401, 1, store.ErrTokenInvalid},
		{"not owner", "5000000000", "user", "opaque", "189", 403, 1, store.ErrForbidden},
		{"not found", "5000000000", "user", "opaque", "215", 404, 1, store.ErrMotionEventNotFound},
		{"dependencies", "5000000000", "user", "opaque", "307", 423, 1, store.ErrMotionEventDeleteLocked},
		{"internal", "5000000000", "user", "opaque", "332", 500, 1, errors.New("SECRET")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubMotionDelete{err: tc.err}
			repo.p = store.Principal{UserID: 7, SessionID: 1, Role: tc.role}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			s.allowQuiescentMotionEventDelete = true
			w := runSwitchWrite(s, http.MethodDelete, path+tc.raw, "", tc.token)
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if tc.status == 200 {
				assertSessionItemJSON(t, env["data"], `{"motion_event":{"id":5000000000}}`)
			}
			if repo.calls != tc.calls || strings.Contains(w.Body.String(), "SECRET") || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("unexpected calls or response: %d %s", repo.calls, w.Body.String())
			}
		})
	}
}

func TestMotionEventDeleteDispatch(t *testing.T) {
	const path = "/v1/motion_events/5000000000"
	repo := &stubMotionDelete{}
	repo.p = store.Principal{UserID: 7, SessionID: 1, Role: "user"}
	s, err := newServer("", func() time.Time { return time.Unix(1700000000, 0) }, repo)
	if err != nil {
		t.Fatal(err)
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", "opaque"), 404, "217")
	s.allowQuiescentMotionEventDelete = true
	for _, p := range []string{path + "/photo", "/v1/motion_events/bulk/1", "/v1/cams/2/motion_events"} {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, p, "", "opaque"), 404, "217")
	}
	if w := runSwitchWrite(s, http.MethodDelete, path+"/", "", "opaque"); w.Code != 307 || repo.calls != 0 || repo.gotToken != "" {
		t.Fatal("redirect or disabled paths reached auth or store")
	}
	for i := 0; i < 10; i++ {
		checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", "opaque"), 200, "009")
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodDelete, path, "", "opaque"), 429, "321")
	if repo.calls != 10 {
		t.Fatal("limited request reached store")
	}
}

func TestMotionEventDeleteOrdinaryOnly(t *testing.T) {
	media := MediaConfig{AllowQuiescentMotionEventDelete: true}
	base, err := newServerWithAccountsAndMedia("", store.Store{}, AuthConfig{}, media)
	if err != nil {
		t.Fatal(err)
	}
	if base.allowQuiescentMotionEventDelete {
		t.Fatal("shared staging constructor enabled delete")
	}
	ordinary, err := NewWithAccountsAndMedia("", store.Store{}, AuthConfig{}, media)
	if err != nil {
		t.Fatal(err)
	}
	if !ordinary.(*server).allowQuiescentMotionEventDelete {
		t.Fatal("ordinary opt-in ignored")
	}
}
