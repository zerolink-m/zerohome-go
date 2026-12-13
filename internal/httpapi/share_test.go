package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ shareRepository = store.Store{}

const (
	shareTestKey = "a sufficiently long synthetic share key"
	streamInput  = `{"type":"stream","device_type":"cams","device_id":4}`
	recordInput  = `{"type":"record","device_type":"cams","device_id":4,"filename":"clip.MP4","ttl_seconds":120}`
)

type stubShares struct {
	stubSessions
	rows      []store.Share
	creates   [][]store.NewShare
	revokes   [][]int64
	authCalls int
}

func (s *stubShares) AuthenticateRequest(ctx context.Context, token, ua string, now time.Time) (store.Principal, error) {
	s.authCalls++
	return s.stubSessions.AuthenticateRequest(ctx, token, ua, now)
}

func (s *stubShares) GetShares(_ context.Context, _ store.Principal, ids []int64) ([]store.Share, error) {
	out := make([]store.Share, 0, len(ids))
	for _, id := range ids {
		for _, row := range s.rows {
			if row.ID == id {
				out = append(out, row)
			}
		}
	}
	return out, nil
}

func (s *stubShares) ListShares(_ context.Context, p store.Principal, _ store.RuntimeQuery) ([]store.Share, int, error) {
	var rows []store.Share
	for _, row := range s.rows {
		if p.Role == "admin" || row.UID == p.UserID {
			rows = append(rows, row)
		}
	}
	return rows, len(rows), nil
}

func (s *stubShares) CreateShares(_ context.Context, p store.Principal, inputs []store.NewShare, now int64) ([]store.Share, error) {
	s.creates = append(s.creates, append([]store.NewShare(nil), inputs...))
	rows := make([]store.Share, 0, len(inputs))
	for i, in := range inputs {
		if in.DeviceID != 4 {
			return nil, store.ErrShareDeviceForbidden
		}
		if in.TTL < in.TTLLimits.Min || in.TTL > in.TTLLimits.Max {
			return nil, store.ErrShareInvalidTTL
		}
		rows = append(rows, store.Share{ID: int64(21 + len(s.rows) + i), UID: p.UserID, Type: in.Type, DeviceType: in.DeviceType, DeviceID: in.DeviceID,
			Filename: in.Filename, AddedAt: now, UpdatedAt: now})
	}
	s.rows = append(s.rows, rows...)
	return rows, nil
}

func (s *stubShares) RevokeShares(_ context.Context, p store.Principal, ids []int64) error {
	s.revokes = append(s.revokes, append([]int64(nil), ids...))
	remove := map[int64]bool{}
	for _, id := range ids {
		for _, row := range s.rows {
			if row.ID == id && (row.UID == p.UserID || p.Role == "admin") {
				remove[id] = true
			}
		}
		if !remove[id] {
			return store.ErrShareNotFound
		}
	}
	rows := s.rows[:0]
	for _, row := range s.rows {
		if !remove[row.ID] {
			rows = append(rows, row)
		}
	}
	s.rows = rows
	return nil
}

func newShareFixture(t *testing.T, cfg AuthConfig) (*server, *stubShares, time.Time) {
	t.Helper()
	now := time.Unix(1_700_000_000, 0)
	repo := &stubShares{stubSessions: stubSessions{p: store.Principal{UserID: 7, Role: "user"}}}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	s.authConfig = cfg
	return s, repo, now
}

func shareRequest(s *server, method, suffix, body, bearer string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/v1/sharings"+suffix, strings.NewReader(body))
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestShareCreateClaimsAndMetadataReads(t *testing.T) {
	s, repo, now := newShareFixture(t, AuthConfig{ShareSecret: shareTestKey, LegacySessionSecret: "separate session key", LegacyAlgorithm: "HS384", ShareMinTTL: 90, ShareMaxTTL: 180})
	for _, tc := range []struct {
		in, kind string
		filename any
		id, ttl  int64
	}{{streamInput, "stream", nil, 21, 90}, {recordInput, "record", "clip.MP4", 22, 120}} {
		w := shareRequest(s, http.MethodPost, "", `{"data":{"sharing":`+tc.in+`}}`, "example")
		env := checkSessionItemEnvelope(t, w, 201, "039")
		sharing := env["data"].(map[string]any)["sharing"].(map[string]any)
		raw := sharing["token"].(string)
		if len(sharing) != 7 || sharing["uid"] != nil || sharing["expires_at"] != float64(now.Unix()+tc.ttl) || w.Header().Get("Cache-Control") != "no-store, no-cache, must-revalidate, max-age=0" || w.Header().Get("Pragma") != "no-cache" || w.Header().Get("Expires") != "0" {
			t.Fatalf("unexpected issuance response: %#v %v", sharing, w.Header())
		}
		claims := jwt.MapClaims{}
		_, err := jwt.ParseWithClaims(raw, claims, func(*jwt.Token) (any, error) { return []byte(shareTestKey), nil },
			jwt.WithValidMethods([]string{"HS384"}), jwt.WithTimeFunc(func() time.Time { return now }), jwt.WithExpirationRequired(), jwt.WithIssuedAt())
		want := jwt.MapClaims{"sha_id": float64(tc.id), "user_id": float64(7), "type": tc.kind, "device_type": "cams", "device_id": float64(4),
			"filename": tc.filename, "iat": float64(now.Unix()), "exp": float64(now.Unix() + tc.ttl)}
		if err != nil || !reflect.DeepEqual(claims, want) {
			t.Fatalf("unexpected share claims: %#v %v", claims, err)
		}
		oldCalls := repo.authCalls
		for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete} {
			path := "/21"
			if method == http.MethodPost {
				path = ""
			}
			checkSessionItemEnvelope(t, shareRequest(s, method, path, "", raw), 401, "167")
		}
		if repo.authCalls != oldCalls {
			t.Fatal("share credential reached session lookup")
		}
	}
	for _, path := range []string{"?limit=2", "/21", "/bulk/22,21,022"} {
		w := shareRequest(s, http.MethodGet, path, "", "example")
		env := checkSessionItemEnvelope(t, w, 200, "000")
		if strings.Contains(w.Body.String(), `"token"`) || strings.Contains(w.Body.String(), `"expires_at"`) {
			t.Fatalf("token fields in read response: %s", w.Body)
		}
		if strings.HasPrefix(path, "/bulk/") {
			data := env["data"].(map[string]any)
			rows := data["sharings"].([]any)
			if len(data) != 1 || len(rows) != 2 || rows[0].(map[string]any)["id"] != float64(22) {
				t.Fatalf("wrong bulk shape or order: %#v", data)
			}
		}
	}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodGet, "", "", "example"), 200, "019")
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodGet, "/21", "", "example"), 404, "215")
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodDelete, "/21", "", "example"), 404, "215")
	repo.p.Role = "admin"
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodGet, "/21", "", "example"), 200, "000")
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodDelete, "/21", "", "example"), 200, "009")
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodGet, "/21", "", "example"), 404, "215")
}

func TestShareBulkAndInvalidInputs(t *testing.T) {
	s, repo, _ := newShareFixture(t, AuthConfig{ShareSecret: shareTestKey, ShareMinTTL: 75, ShareMaxTTL: 120})
	unauthorized := strings.Replace(streamInput, `"device_id":4`, `"device_id":8`, 1)
	body := `{"data":{"sharings":[` + streamInput + `,` + unauthorized + `]}}`
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodPost, "/bulk", body, "example"), 403, "189")
	if len(repo.creates) != 1 || len(repo.creates[0]) != 2 || len(repo.rows) != 0 {
		t.Fatalf("atomic create dispatched as %+v, rows %+v", repo.creates, repo.rows)
	}
	partial := body[:len(body)-1] + `,"options":{"partial_allowed":true}}`
	w := shareRequest(s, http.MethodPost, "/bulk", partial, "example")
	env := checkSessionItemEnvelope(t, w, 201, "041")
	data := env["data"].(map[string]any)["sharings"].(map[string]any)
	if len(data["succeeded"].([]any)) != 1 || data["failed"].([]any)[0].(map[string]any)["id"] != float64(1) || len(repo.rows) != 1 {
		t.Fatalf("unexpected partial creation: %#v", data)
	}
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodPost, "", `{"data":{"sharing":`+strings.Replace(recordInput, `120`, `121`, 1)+`}}`, "example"), 400, "392")
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodPost, "", `{"data":{"sharing":`+strings.Replace(streamInput, `4}`, `4,"filename":"clip.mp4"}`, 1)+`}}`, "example"), 422, "269")
	checkSessionItemEnvelope(t, shareRequest(s, http.MethodDelete, "/bulk/21,999", "", "example"), 404, "215")
	if len(repo.rows) != 1 || !reflect.DeepEqual(repo.revokes, [][]int64{{21, 999}}) {
		t.Fatalf("atomic revoke dispatched as %v, rows %+v", repo.revokes, repo.rows)
	}
	w = shareRequest(s, http.MethodDelete, "/bulk/21,999?partial_allowed=true", "", "example")
	env = checkSessionItemEnvelope(t, w, 200, "012")
	assertSessionItemJSON(t, env["data"], `{"sharings":{"succeeded":[{"id":21}],"failed":[{"id":999,"error":{"error":"Ссылка не найдена"}}]}}`)
	w = shareRequest(s, http.MethodDelete, "/bulk/21,999?partial_allowed=true", "", "example")
	checkSessionItemEnvelope(t, w, 404, "215")
}

func TestShareReadWriteRateBudgets(t *testing.T) {
	s, _, _ := newShareFixture(t, AuthConfig{ShareSecret: shareTestKey})
	for range 20 {
		checkSessionItemEnvelope(t, shareRequest(s, http.MethodDelete, "/99", "", "example"), 404, "215")
	}
	w := shareRequest(s, http.MethodPost, "/bulk", "", "example")
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "20" {
		t.Fatalf("wrong share write limit: %v", w.Header())
	}
	for range 60 {
		checkSessionItemEnvelope(t, shareRequest(s, http.MethodGet, "", "", "example"), 200, "019")
	}
	w = shareRequest(s, http.MethodGet, "/bulk/99", "", "example")
	checkSessionItemEnvelope(t, w, 429, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "60" {
		t.Fatalf("wrong share read limit: %v", w.Header())
	}
}

func TestShareFailsClosedBeforeWrites(t *testing.T) {
	for _, cfg := range []AuthConfig{
		{LegacySessionSecret: shareTestKey},
		{ShareSecret: shareTestKey, LegacyAlgorithm: "none"},
		{ShareSecret: shareTestKey, ShareMinTTL: -1},
		{ShareSecret: shareTestKey, ShareMinTTL: 120, ShareMaxTTL: 100},
		{ShareSecret: shareTestKey, ShareMaxTTL: store.ShareTTLCeiling + 1},
	} {
		s, repo, _ := newShareFixture(t, cfg)
		checkSessionItemEnvelope(t, shareRequest(s, http.MethodPost, "", `{"data":{"sharing":`+streamInput+`}}`, "example"), 500, "332")
		if len(repo.creates) != 0 {
			t.Fatal("invalid share signing config reached repository")
		}
	}
}
