package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestGlobalSettingProjection(t *testing.T) {
	for _, tc := range []struct{ key, raw, expected string }{
		{"HLS_ENABLED", `true`, `true`},
		{"HLS_PLAYLIST_SIZE", `10`, `10`},
		{"STARTUP_WARMUP_TIMEOUT_SECONDS", `2.5`, `2.5`},
		{"WEBRTC_TURN_CREDENTIAL_TTL_SECONDS", `3600`, `3600`},
		{"S3_ENDPOINT", `"https://storage.example.invalid:9000"`, `"https://storage.example.invalid:9000"`},
		{"WEBRTC_TURNS_SERVER", `"turns:[2001:db8::1]:5349?transport=tcp"`, `"turns:[2001:db8::1]:5349?transport=tcp"`},
		{"JWT_SECRET_SESSION", `"not-for-output"`, `{"configured":true}`},
		{"JWT_SECRET_SHARE", `"\u001f \t"`, `{"configured":false}`},
		{"SESSION_TOKEN_TTL_SECONDS", `86400`, `{"configured":true}`},
		{"SHARE_TOKEN_MAX_TTL_SECONDS", `0`, `{"configured":false}`},
	} {
		t.Run(tc.key, func(t *testing.T) {
			setting, err := ProjectGlobalSetting(tc.key, []byte(tc.raw))
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(setting)
			if want := `{"key":"` + tc.key + `","value":` + tc.expected + `}`; err != nil || string(got) != want {
				t.Fatalf("got %s, %v; want %s", got, err, want)
			}
		})
	}
	for _, key := range []string{"JWT_SECRET_ACCESS", "JWT_SECRET_ACCESS_ADMIN", "CLUSTER_SECRET", "WEBRTC_TURN_SECRET", "S3_ACCESS_KEY", "S3_SECRET_KEY"} {
		setting, err := ProjectGlobalSetting(key, []byte(`"secret-marker"`))
		if err != nil || setting.value != (configuredSetting{true}) {
			t.Errorf("expected configured projection for %s", key)
		}
	}
	for _, key := range []string{"DB_PASSWORD", "CACHE_DIR", "WEBRTC_PUBLIC_IP", "FUTURE_SETTING", "UNCLASSIFIED_SECRET", "jwt_secret_session", "JWT_SECRET_SESSION "} {
		if _, err := ProjectGlobalSetting(key, []byte(`"secret-marker"`)); !errors.Is(err, ErrGlobalSettingNotFound) {
			t.Errorf("expected safe miss for %s, got %v", key, err)
		}
	}
	for _, tc := range []struct{ key, raw string }{
		{"HLS_ENABLED", `null`}, {"HLS_ENABLED", `"false"`}, {"JWT_ALGORITHM", `{"secret":"secret-marker"}`},
		{"JWT_SECRET_SHARE", `["secret-marker"]`}, {"JWT_SECRET_SESSION", `"valid" true`},
		{"S3_ENDPOINT", `"https://name:secret-marker@storage.example.invalid"`},
		{"TELEGRAM_API_BASE", `"https://gateway.example.invalid/secret-marker"`},
		{"S3_ENDPOINT", `"https://storage.example.invalid/?api_key=secret-marker"`},
		{"WEBRTC_TURN_SERVER", `"turn:name:secret-marker@turn.example.invalid"`},
		{"WEBRTC_TURNS_SERVER", `"turns:turn.example.invalid?credential=secret-marker"`},
	} {
		if _, err := ProjectGlobalSetting(tc.key, []byte(tc.raw)); !errors.Is(err, errInvalidGlobalSetting) {
			t.Errorf("expected safe error for invalid %s, got %v", tc.key, err)
		}
	}
	if _, err := json.Marshal(GlobalSetting{}); !errors.Is(err, errInvalidGlobalSetting) {
		t.Fatalf("expected fail closed for empty projection, got %v", err)
	}
}

func TestStoreGlobalSettingRead(t *testing.T) {
	ctx := context.Background()
	admin := Principal{UserID: 1, Role: "admin"}
	key := "JWT_SECRET_SHARE"
	s := testStore(t, step{kind: "begin"},
		step{kind: "query", query: globalSettingSQL + "= CAST(? AS BINARY)", args: []any{key}, data: [][]driver.Value{{key, []byte(`"secret-marker"`)}}},
		step{kind: "query", query: globalRevisionSQL, data: [][]driver.Value{{int64(42)}}}, step{kind: "commit"})
	got, revision, err := s.GetGlobalSetting(ctx, admin, key)
	if err != nil || revision != 42 || got.value != (configuredSetting{true}) {
		t.Fatalf("expected redacted setting and correct revision, got revision %d, err %v", revision, err)
	}

	s = testStore(t, step{kind: "begin"},
		step{kind: "query", query: globalSettingSQL + "= CAST(? AS BINARY)", args: []any{key}}, step{kind: "rollback"})
	if _, _, err := s.GetGlobalSetting(ctx, admin, key); !errors.Is(err, ErrGlobalSettingNotFound) {
		t.Fatalf("expected missing row error, got %v", err)
	}
	if _, _, err := (Store{}).GetGlobalSetting(ctx, admin, "CACHE_DIR"); !errors.Is(err, ErrGlobalSettingNotFound) {
		t.Fatalf("expected non-global key to be rejected before DB, got %v", err)
	}
	for _, p := range []Principal{{Role: "admin"}, {UserID: 1, Role: "user"}, {UserID: 1, Role: "ADMIN"}} {
		if _, _, err := (Store{}).GetGlobalSetting(ctx, p, key); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected single read forbidden before DB, got %v", err)
		}
		if _, _, _, err := (Store{}).ListGlobalSettings(ctx, p, RuntimeQuery{}); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected list forbidden before DB, got %v", err)
		}
	}
}

func TestStoreGlobalSettingList(t *testing.T) {
	ctx := context.Background()
	admin := Principal{UserID: 7, Role: "admin"}
	q := RuntimeQuery{Limit: 1, Offset: 2,
		Sort:   []filtering.SortTerm{{Field: "key", Desc: true}},
		Search: []listquery.SearchTerm{{Field: "key", Method: "starts", Value: "jwt_secret_"}}}
	stmt := globalSettingSQL + "IN (?, ?, ?, ?) ORDER BY CAST(`key` AS BINARY) DESC"
	args := []any{"JWT_SECRET_ACCESS", "JWT_SECRET_ACCESS_ADMIN", "JWT_SECRET_SESSION", "JWT_SECRET_SHARE"}
	s := testStore(t, step{kind: "begin"},
		step{kind: "query", query: stmt, args: args, data: [][]driver.Value{
			{"JWT_SECRET_SHARE", []byte(`"hidden-first"`)}, {"JWT_SECRET_SESSION", []byte(`"hidden-second"`)},
			{"JWT_SECRET_ACCESS_ADMIN", []byte(`""`)}, {"JWT_SECRET_ACCESS", []byte(`"last-hidden"`)},
		}}, step{kind: "query", query: globalRevisionSQL}, step{kind: "commit"})
	items, total, revision, err := s.ListGlobalSettings(ctx, admin, q)
	if err != nil || total != 4 || revision != 0 || len(items) != 1 || items[0] != (GlobalSetting{"JWT_SECRET_ACCESS_ADMIN", configuredSetting{false}}) {
		t.Fatalf("unexpected page: %d item(s), total %d, revision %d, error %v", len(items), total, revision, err)
	}

	q.Offset = 0
	s = testStore(t, step{kind: "begin"},
		step{kind: "query", query: stmt, args: args, data: [][]driver.Value{{"FUTURE_SECRET", []byte(`"hidden"`)}}}, step{kind: "rollback"})
	if items, _, _, err := s.ListGlobalSettings(ctx, admin, q); items != nil || !errors.Is(err, errInvalidGlobalSetting) {
		t.Fatalf("unexpected row must fail closed, got %d item(s), error %v", len(items), err)
	}
}
