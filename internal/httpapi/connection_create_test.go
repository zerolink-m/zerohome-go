package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ connectionCreateRepository = store.Store{}

type stubConnectionCreate struct {
	stubConnectionPatch
	creates int
}

func (s *stubConnectionCreate) CreateDisabledConnection(_ context.Context, p store.Principal, _ store.DisabledConnection, _ time.Time) (store.ConnectionMetadata, error) {
	s.creates++
	s.principal = p
	s.row.ID++
	return s.row, s.err
}

func connectionPost(s *server, suffix, body, auth string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/v1/connections"+suffix, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if auth != "" {
		r.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

const disabledTuya = `{"data":{"connection":{"name":" Home ","provider":"tuya_cloud","meta":{"endpoint":"eu","access_id":"aid","access_secret":"hidden-value"},"enabled":0}}}`

func TestConnectionCreateWire(t *testing.T) {
	for _, tc := range []struct{ role, provider, body, meta string }{
		{"user", "tuya_cloud", disabledTuya, `{"endpoint":"eu","access_id":"aid","tuya_uid":null}`},
		{"admin", "ufanet-smart-home", `{"data":{"connection":{"name":" Home ","provider":"ufanet-smart-home","meta":{"contract":"001","password":"hidden-value"},"enabled":false}}}`, `{"contract":"001"}`},
	} {
		t.Run(tc.role, func(t *testing.T) {
			repo := &stubConnectionCreate{}
			repo.p = store.Principal{UserID: 8, Role: tc.role}
			repo.row = store.ConnectionMetadata{UID: 8, Provider: tc.provider, Name: " Home ", Status: "unknown", Meta: map[string]json.RawMessage{
				"access_id": []byte(`"aid"`), "endpoint": []byte(`"eu"`), "contract": []byte(`"001"`), "password": []byte(`"hidden-value"`), "access_secret": []byte(`"hidden-value"`),
			}}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			for i := 1; i <= 2; i++ {
				w := connectionPost(s, "", tc.body, "Bearer view")
				env := checkSessionItemEnvelope(t, w, 201, "039")
				row := env["data"].(object)["connection"].(object)
				assertSessionItemJSON(t, row["meta"], tc.meta)
				if row["id"] != float64(i) || row["uid"] != float64(8) || row["enabled"] != float64(0) || row["status"] != "unknown" || repo.principal != repo.p || repo.creates != i || w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "hidden-value") {
					t.Fatal("unexpected disabled create response or principal")
				}
			}
		})
	}
}

func TestConnectionCreateGuards(t *testing.T) {
	change := func(from, to string) string { return strings.Replace(disabledTuya, from, to, 1) }
	for _, tc := range []struct {
		label, body, code string
		status            int
		repoErr           error
	}{
		{"anonymous", disabledTuya, "177", 401, nil},
		{"invalid principal", disabledTuya, "167", 401, nil},
		{"no data", `{"data":{}}`, "269", 422, nil},
		{"required", `{"data":{"connection":{}}}`, "269", 422, nil},
		{"foreign owner", change(`"enabled"`, `"uid":9,"enabled"`), "269", 422, nil},
		{"unknown provider", change("tuya_cloud", "local"), "269", 422, nil},
		{"empty name", change(" Home ", ""), "269", 422, nil},
		{"too long", change(" Home ", strings.Repeat("界", 256)), "269", 422, nil},
		{"invalid endpoint", change(`"eu"`, `"https://openapi.tuyaeu.com"`), "269", 422, nil},
		{"extra metadata", change(`"endpoint"`, `"password":"hidden-value","endpoint"`), "269", 422, nil},
		{"invalid ufanet", `{"data":{"connection":{"name":"x","provider":"ufanet-smart-home","meta":{"password":"hidden-value"}}}}`, "269", 422, nil},
		{"null", change(`"enabled":0`, `"enabled":null`), "269", 422, nil},
		{"string", change(`"enabled":0`, `"enabled":"0"`), "269", 422, nil},
		{"underflow", change(`"enabled":0`, `"enabled":1e-500`), "269", 422, nil},
		{"default enabled", change(`,"enabled":0`, ""), "353", 501, nil},
		{"enabled", change(`"enabled":0`, `"enabled":1`), "353", 501, nil},
		{"key unavailable", disabledTuya, "373", 503, store.ErrConnectionKeyUnavailable},
		{"driver failure", disabledTuya, "332", 500, errors.New("hidden-value")},
		{"foreign projection", disabledTuya, "332", 500, nil},
		{"activated projection", disabledTuya, "332", 500, nil},
	} {
		t.Run(tc.label, func(t *testing.T) {
			repo := &stubConnectionCreate{}
			repo.p = store.Principal{UserID: 7, Role: "admin"}
			repo.err = tc.repoErr
			repo.row = store.ConnectionMetadata{UID: 7, Provider: "tuya_cloud", Name: " Home ", Status: "unknown"}
			auth := "Bearer view"
			switch tc.label {
			case "anonymous":
				auth = ""
			case "invalid principal":
				repo.p.Role = "guest"
			case "foreign projection":
				repo.row.UID = 8
			case "activated projection":
				repo.row.Enabled = 1
			}
			s, err := newServer("", time.Now, repo)
			if err != nil {
				t.Fatal(err)
			}
			w := connectionPost(s, "", tc.body, auth)
			checkSessionItemEnvelope(t, w, tc.status, tc.code)
			if strings.Contains(w.Body.String(), "hidden-value") || (repo.creates != 0) != (tc.status == 500 || tc.status == 503) {
				t.Fatalf("unexpected disclosure or store calls: %d", repo.creates)
			}
		})
	}
}

func TestConnectionCreateWriteBudget(t *testing.T) {
	repo := &stubConnectionCreate{}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	w := connectionPost(s, "/?partial_allowed=false", disabledTuya, "")
	if w.Code != 307 || !strings.HasSuffix(w.Header().Get("Location"), "/v1/connections?partial_allowed=false") {
		t.Fatal("wrong redirect")
	}
	for i := 0; i < 10; i++ {
		checkSessionItemEnvelope(t, connectionPost(s, "", disabledTuya, ""), 401, "177")
	}
	checkSessionItemEnvelope(t, connectionPatchRequest(s, "/1", "", ""), 429, "321")
}
