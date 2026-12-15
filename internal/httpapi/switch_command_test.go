package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ switchCommandRepository = store.Store{}

type commandRepo struct {
	stubAccounts
	activity int
	actor    store.Principal
	at       time.Time
	err      error
}

func (r *commandRepo) CommandSwitch(ctx context.Context, p store.Principal, id, state int64, c store.SwitchCommander) (time.Time, error) {
	if p != r.p || id != c.SwitchID {
		return time.Time{}, store.ErrSwitchNotFound
	}
	if r.err != nil {
		return time.Time{}, r.err
	}
	observed, ok, err := c.Set(ctx, state)
	if err != nil || !ok || observed != state {
		return time.Time{}, store.ErrSwitchUnconfirmed
	}
	return time.Unix(12345, 0), nil
}
func (r *commandRepo) RecordSwitchUsed(_ context.Context, id int64, p *store.Principal, at time.Time) error {
	if id == 42 {
		r.activity++
		r.actor = *p
		r.at = at
	}
	return errors.New("private telemetry failure")
}

func TestSwitchCommand(t *testing.T) {
	const path = "/v1/switches/42/state"
	const on = `{"data":{"state":{"state":1}}}`
	repo := new(commandRepo)
	repo.p = store.Principal{UserID: 7, SessionID: 4, Role: "user"}
	var calls []int64
	c := store.SwitchCommander{SwitchID: 42, OwnerID: 7, DeviceID: "fixture", IP: netip.MustParseAddr("192.0.2.1"), Set: func(ctx context.Context, state int64) (int64, bool, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("missing deadline")
		}
		calls = append(calls, state)
		return state, true, nil
	}}
	post := func(h http.Handler, url, body, token string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", url, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		h.ServeHTTP(w, r)
		return w
	}
	normal, err := NewWithAccounts("", repo, AuthConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if w := post(normal, path, on, "token"); w.Code != 404 {
		t.Fatalf("default route: %d", w.Code)
	}
	if _, err := NewWithAccountsAndSwitchCommander("", repo, AuthConfig{}, store.SwitchCommander{}); err == nil {
		t.Fatal("empty commander enabled")
	}
	h, err := NewWithAccountsAndSwitchCommander("", repo, AuthConfig{}, c)
	if err != nil {
		t.Fatal(err)
	}
	if w := post(h, "/v1/switches/42/open", on, "token"); w.Code != 404 {
		t.Fatalf("open route: %d", w.Code)
	}
	for _, value := range []string{`"1"`, `true`, `null`, `1.0`, `1e0`, `2`, `-1`, `1,"ip":"private"`} {
		w := post(h, path, strings.Replace(on, "1", value, 1), "token")
		checkSessionItemEnvelope(t, w, 422, "269")
	}
	checkSessionItemEnvelope(t, post(h, path, on, ""), 401, "177")
	repo.p.SessionID = 0
	checkSessionItemEnvelope(t, post(h, path, on, "token"), 401, "167")
	repo.p.SessionID = 4
	repo.p.UserID = 8
	checkSessionItemEnvelope(t, post(h, path, on, "token"), 404, "215")
	repo.p.UserID = 7
	repo.err = store.ErrSwitchNotFound
	checkSessionItemEnvelope(t, post(h, path, on, "token"), 404, "215")
	repo.err = store.ErrSwitchUnconfirmed
	checkSessionItemEnvelope(t, post(h, path, on, "token"), 502, "363")
	if len(calls) != 0 || repo.activity != 0 {
		t.Fatal("failure dispatched or recorded activity")
	}
	repo.err = nil
	for _, value := range []string{"0", "1"} {
		w := post(h, path, strings.Replace(on, "1", value, 1), "token")
		env := checkSessionItemEnvelope(t, w, 200, "000")
		assertSessionItemJSON(t, env["data"], `{"state":{"state":`+value+`,"state_updated_at":12345}}`)
		if w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "private") {
			t.Fatal("unsafe response")
		}
	}
	if len(calls) != 2 || calls[0] != 0 || calls[1] != 1 || repo.activity != 2 || repo.actor != repo.p || repo.at.Unix() != 12345 {
		t.Fatal("incorrect dispatch or activity")
	}
	for range 5 {
		checkSessionItemEnvelope(t, post(h, path, on, "token"), 200, "000")
	}
	checkSessionItemEnvelope(t, post(h, path, on, "token"), 429, "321")
	if len(calls) != 7 || repo.activity != 7 {
		t.Fatal("throttled request dispatched")
	}
}
