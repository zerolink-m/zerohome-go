package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ cameraMotionControlRepository = store.Store{}

const motionBase = "/v1/cams/5000000000/motion/"

type stubCameraMotion struct {
	stubSessions
	accountRepository
	paused        bool
	active        *bool
	reads, writes int
	err           error
}

func (s *stubCameraMotion) check(ctx context.Context, p store.Principal, id int64, token, ua string) error {
	if _, ok := ctx.Deadline(); !ok || p != s.p || id != 5000000000 || token != "opaque" || token != s.gotToken || ua != s.gotUA || ua != "fixture" {
		return errors.New("unexpected session or camera")
	}
	return s.err
}

func (s *stubCameraMotion) ReadCameraMotionStatus(ctx context.Context, p store.Principal, id int64, token, ua string) (store.CameraMotionStatus, error) {
	s.reads++
	return store.CameraMotionStatus{Paused: s.paused, Active: s.active}, s.check(ctx, p, id, token, ua)
}

func (s *stubCameraMotion) SetCameraMotionPaused(ctx context.Context, p store.Principal, id int64, token, ua string, paused bool) error {
	s.writes++
	if err := s.check(ctx, p, id, token, ua); err != nil {
		return err
	}
	s.paused = paused
	return nil
}

func motionControlServer(t *testing.T, enabled bool) (*server, *stubCameraMotion) {
	t.Helper()
	repo := &stubCameraMotion{accountRepository: &stubAccounts{}}
	repo.p = store.Principal{UserID: 7, SessionID: 2, Role: "user"}
	h, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, MediaConfig{EnableCameraMotionControl: enabled})
	if err != nil {
		t.Fatal(err)
	}
	s := h.(*server)
	s.now = func() time.Time { return time.Unix(1700000000, 0) }
	return s, repo
}

func motionRequest(s *server, method, path, extraHeader string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	r.Header.Set("Authorization", "Bearer opaque")
	r.Header.Set("User-Agent", "fixture")
	if extraHeader != "" {
		r.Header.Add(extraHeader, "duplicate")
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestCameraMotionControlIntent(t *testing.T) {
	s, repo := motionControlServer(t, true)
	for _, tc := range []struct {
		method, action string
		paused         bool
	}{
		{"GET", "status", false}, {"POST", "stop", true}, {"POST", "stop", true}, {"GET", "status", true}, {"POST", "start", false}, {"GET", "status", false},
	} {
		if tc.action == "start" {
			repo.p.Role = "admin"
		}
		w := motionRequest(s, tc.method, motionBase+tc.action, "")
		env := checkSessionItemEnvelope(t, w, 200, "000")
		extra := ""
		if tc.method == "GET" {
			extra = `,"motion_active":null`
		}
		assertSessionItemJSON(t, env["data"], fmt.Sprintf(`{"cam":{"id":5000000000,"motion_paused":%t%s}}`, tc.paused, extra))
		if repo.paused != tc.paused || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal(w.Body.String())
		}
	}
	if repo.reads != 3 || repo.writes != 3 {
		t.Fatal("unexpected store calls")
	}
}

func TestCameraMotionControlAdminStatus(t *testing.T) {
	s, repo := motionControlServer(t, true)
	repo.p.Role = "admin"
	for _, active := range []bool{false, true} {
		repo.active = &active
		repo.paused = active // Neither value can be inferred by inverting intent.
		w := motionRequest(s, "GET", motionBase+"status", "")
		env := checkSessionItemEnvelope(t, w, 200, "000")
		assertSessionItemJSON(t, env["data"], fmt.Sprintf(`{"cam":{"id":5000000000,"motion_paused":%t,"motion_active":%t}}`, active, active))
	}
}

func TestCameraMotionControlDispatch(t *testing.T) {
	if _, err := newServerWithAccountsAndMedia("", store.Store{}, AuthConfig{}, MediaConfig{EnableCameraMotionControl: true}); err == nil {
		t.Fatal("shared staging constructor accepted opt-in")
	}
	for _, enabled := range []bool{false, true} {
		s, repo := motionControlServer(t, enabled)
		for _, tc := range []struct{ method, path string }{
			{"POST", motionBase + "status"}, {"GET", motionBase + "start"}, {"GET", motionBase + "stop"}, {"POST", motionBase + "stop/x"}, {"POST", "/v1/cams/5000000000%2Fmotion/stop"},
		} {
			checkSessionItemEnvelope(t, motionRequest(s, tc.method, tc.path, ""), 404, "217")
		}
		if !enabled {
			checkSessionItemEnvelope(t, motionRequest(s, "GET", motionBase+"status", ""), 404, "217")
			for _, action := range []string{"start", "stop"} {
				checkSessionItemEnvelope(t, motionRequest(s, "POST", motionBase+action, ""), 404, "217")
			}
		}
		if repo.gotToken != "" || repo.reads+repo.writes != 0 {
			t.Fatal("unmatched route reached auth or store")
		}
	}
}

func TestCameraMotionControlFailures(t *testing.T) {
	s, repo := motionControlServer(t, true)
	checkSessionItemEnvelope(t, runSwitchWrite(s, "GET", motionBase+"status?token=opaque", "", ""), 401, "177")
	for _, h := range []string{"Authorization", "User-Agent"} {
		checkSessionItemEnvelope(t, motionRequest(s, "POST", motionBase+"stop", h), 401, "167")
	}
	if repo.gotToken != "" {
		t.Fatal("ambiguous credentials reached auth")
	}
	for _, raw := range []string{"0", "-1", "01", "+1", "1.0", "9223372036854775808"} {
		checkSessionItemEnvelope(t, motionRequest(s, "POST", "/v1/cams/"+raw+"/motion/stop", ""), 422, "269")
	}
	repo.p.Role = "guest"
	checkSessionItemEnvelope(t, motionRequest(s, "GET", motionBase+"status", ""), 401, "167")
	repo.p.Role = "user"
	repo.p.SessionID = 0
	checkSessionItemEnvelope(t, motionRequest(s, "POST", motionBase+"stop", ""), 401, "167")
	if repo.reads+repo.writes != 0 {
		t.Fatal("invalid request reached store")
	}
	repo.p.SessionID = 2
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{store.ErrTokenInvalid, 401, "167"}, {store.ErrForbidden, 403, "189"}, {store.ErrCameraNotFound, 404, "215"}, {store.ErrMotionCameraIneligible, 404, "215"}, {errors.New("SECRET"), 500, "332"},
	} {
		repo.err = tc.err
		for _, w := range []*httptest.ResponseRecorder{motionRequest(s, "GET", motionBase+"status", ""), motionRequest(s, "POST", motionBase+"stop", "")} {
			checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if strings.Contains(w.Body.String(), "SECRET") || strings.Contains(w.Body.String(), "motion_paused") || strings.Contains(w.Body.String(), "motion_active") || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatal(w.Body.String())
			}
		}
	}
}

func TestCameraMotionControlLimits(t *testing.T) {
	s, repo := motionControlServer(t, true)
	for i := 0; i < 20; i++ {
		checkSessionItemEnvelope(t, motionRequest(s, "POST", motionBase+[]string{"start", "stop"}[i%2], ""), 200, "000")
	}
	checkSessionItemEnvelope(t, motionRequest(s, "POST", motionBase+"start", ""), 429, "321")
	for i := 0; i < 60; i++ {
		checkSessionItemEnvelope(t, motionRequest(s, "GET", motionBase+"status", ""), 200, "000")
	}
	checkSessionItemEnvelope(t, motionRequest(s, "GET", motionBase+"status", ""), 429, "321")
	if repo.reads != 60 || repo.writes != 20 {
		t.Fatal("limited request reached store")
	}
}
