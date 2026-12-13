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

var _ switchCreateRepository = store.Store{}

const customSwitchInput = `{"control_protocol":"custom","control_metadata":{"on":{"request":{"url":"http://1.1.1.1/on","method":"GET"}},"off":{"request":{"url":"http://1.1.1.1/off","method":"GET"}}}}`
const localSwitchInput = `{"control_protocol":"tuya_local","control_metadata":{"device_id":"d","ip":"192.0.2.1","local_key":"SECRET","version":"3.3"}}`

type stubSwitchCreate struct {
	stubSwitchWrite
	inputs  []store.ManualSwitch
	created []store.SwitchCreateResult
}

func (s *stubSwitchCreate) CreateSwitches(_ context.Context, p store.Principal, inputs []store.ManualSwitch, partial bool, _ time.Time) ([]store.SwitchCreateResult, error) {
	s.principal, s.inputs, s.partial = p, inputs, partial
	s.calls++
	return s.created, s.err
}

func TestSwitchCreateWire(t *testing.T) {
	p := store.Principal{UserID: 7, Role: "admin"}
	zero, protocol := int64(0), "custom"
	ok := store.SwitchCreateResult{Switch: store.SwitchMetadata{ID: 13, Owner: 7, Notify: &zero, ControlProtocol: &protocol, ControlMetadata: []byte(`{"on":{},"off":{}}`), StateUpdatedAt: 50, AddedAt: 50, UpdatedAt: 50}}
	denied := store.SwitchCreateResult{Err: store.ErrSwitchTuyaLocalDenied}
	foreign := ok
	foreign.Switch.Owner = 8
	const invalid = `{"control_protocol":"bad"}`
	for _, tc := range []struct {
		name, items   string
		bulk, partial bool
		rows          []store.SwitchCreateResult
		err           error
		status        int
		code          string
		count         int
	}{
		{"single", customSwitchInput, false, false, []store.SwitchCreateResult{ok}, nil, 201, "039", 1},
		{"bulk", customSwitchInput, true, false, []store.SwitchCreateResult{ok}, nil, 201, "039", 1},
		{"forbidden", localSwitchInput, false, false, nil, store.ErrSwitchTuyaLocalDenied, 403, "385", 1},
		{"atomic", customSwitchInput + "," + localSwitchInput, true, false, nil, store.ErrSwitchTuyaLocalDenied, 403, "385", 2},
		{"atomic validation", customSwitchInput + "," + invalid, true, false, nil, nil, 422, "269", 0},
		{"partial", invalid + "," + customSwitchInput + "," + localSwitchInput, true, true, []store.SwitchCreateResult{ok, denied}, nil, 201, "041", 2},
		{"all forbidden", localSwitchInput, true, true, []store.SwitchCreateResult{denied}, nil, 403, "385", 1},
		{"mixed errors", localSwitchInput + "," + invalid, true, true, []store.SwitchCreateResult{denied}, nil, 422, "269", 1},
		{"all invalid", invalid, true, true, nil, nil, 422, "269", 0},
		{"empty", "", true, false, nil, nil, 400, "073", 0},
		{"oversize", strings.Repeat("{},", 100) + "{}", true, false, nil, nil, 400, "132", 0},
		{"foreign", customSwitchInput, false, false, []store.SwitchCreateResult{foreign}, nil, 500, "332", 1},
		{"sql error", localSwitchInput, true, true, nil, errors.New("SECRET"), 500, "332", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &stubSwitchCreate{created: tc.rows}
			repo.p, repo.err = p, tc.err
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			path, body := "/v1/switches", `{"data":{"switch":`+tc.items+`}}`
			if tc.bulk {
				path += "/bulk"
				body = `{"data":{"switches":[` + tc.items + `]}}`
			}
			if tc.partial || !tc.bulk {
				path += "?partial_allowed=true"
			}
			w := runSwitchWrite(s, http.MethodPost, path, body, "token")
			env := checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if strings.Contains(w.Body.String(), "SECRET") || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatal("unsafe response")
			}
			if len(repo.inputs) != tc.count || (tc.count == 0 && repo.calls != 0) || tc.count > 0 && (repo.principal != p || repo.partial != tc.partial || repo.calls != 1) {
				t.Fatal("unexpected storage call")
			}
			data := env["data"].(map[string]any)
			switch tc.name {
			case "single":
				assertSessionItemJSON(t, data, `{"switch":{"id":13,"owner":7,"name":"","enabled":0,"notify":0,"control_protocol":"custom","control_metadata":{"on":{},"off":{}},"state":0,"state_updated_at":50,"last_used":null,"last_used_by":null,"added_at":50,"updated_at":50,"children":null}}`)
			case "bulk":
				if len(data["switches"].([]any)) != 1 {
					t.Fatal("missing result")
				}
			case "partial":
				batch := data["switches"].(map[string]any)
				failed := batch["failed"].([]any)
				if len(batch["succeeded"].([]any)) != 1 || len(failed) != 2 {
					t.Fatal("missing results")
				}
				assertSessionItemJSON(t, failed[0].(map[string]any)["id"], `0`)
				assertSessionItemJSON(t, failed[1].(map[string]any)["id"], `2`)
			case "all forbidden", "mixed errors", "all invalid":
				if len(data["switches"].(map[string]any)["succeeded"].([]any)) != 0 {
					t.Fatal("unexpected success")
				}
			}
		})
	}
}

func TestSwitchCreateGuards(t *testing.T) {
	repo := &stubSwitchCreate{}
	repo.p = store.Principal{UserID: 7, Role: "user"}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/v1/switches"
	const body = `{"data":{"switch":` + customSwitchInput + `}}`
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodPost, path, body, ""), 401, "177")
	for _, item := range []string{`{"owner":1}`, `{"control_protocol":"ufanet-smart-home"}`, `{"control_protocol":"tuya_cloud","control_metadata":{"access_secret":"SECRET"}}`, strings.Replace(localSwitchInput, `"version"`, `"unknown"`, 1), `{"enabled":"1",` + customSwitchInput[1:], `{"connection_id":2,` + customSwitchInput[1:], `{"name":"` + strings.Repeat("я", 256) + `",` + customSwitchInput[1:]} {
		w := runSwitchWrite(s, http.MethodPost, path, `{"data":{"switch":`+item+`}}`, "token")
		checkSessionItemEnvelope(t, w, 422, "269")
		if strings.Contains(w.Body.String(), "SECRET") {
			t.Fatal("reflected credential")
		}
	}
	if repo.calls != 0 {
		t.Fatal("invalid request reached SQL")
	}
	if w := runSwitchWrite(s, http.MethodPost, path+"/bulk/", body, "token"); w.Code != 307 {
		t.Fatal("missing redirect")
	}
	for i := 0; i < 12; i++ {
		runSwitchWrite(s, http.MethodPost, path, body, "")
	}
	checkSessionItemEnvelope(t, runSwitchWrite(s, http.MethodPatch, path+"/12", `{"data":{"switch":{}}}`, "token"), 429, "321")
}
