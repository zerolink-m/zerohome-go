package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

// HTTP detects optional capabilities by interface assertion. Compare bound
// methods so the receiver type is excluded from the signature.
func TestTuyaRepositoryPreservesStoreMethods(t *testing.T) {
	plain := reflect.ValueOf(ordinaryRepository(store.Store{}, nil))
	wrapped := reflect.ValueOf(ordinaryRepository(store.Store{}, tuyaTransport{}))
	for i := 0; i < plain.NumMethod(); i++ {
		name := plain.Type().Method(i).Name
		if method := wrapped.MethodByName(name); !method.IsValid() || method.Type() != plain.Method(i).Type() {
			t.Errorf("lost repository method %s", name)
		}
	}
}

func TestTuyaManualSyncMySQL(t *testing.T) {
	server := testmysql.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg, err := mysql.ParseDSN(server.DSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DBName = "tuya_fixture"
	if _, err := server.Admin.ExecContext(ctx, "CREATE DATABASE tuya_fixture"); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, cfg.DBName)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	ddl, err := os.ReadFile("../../internal/store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}
	exec(`CREATE TABLE alembic_version(version_num VARCHAR(64))`)
	exec(`INSERT INTO alembic_version VALUES (?)`, supportedRevision)
	exec(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES
 (7,'A','B','owner@example.invalid','','user',1,1),(8,'C','D','other@example.invalid','','admin',1,1)`)
	owner, other := strings.Repeat("a", 43), strings.Repeat("b", 43)
	exec(`CREATE TABLE sessions (id INT PRIMARY KEY,uid INT,token_hash CHAR(64),ua VARCHAR(32),last_seen BIGINT)`)
	exec(`INSERT INTO sessions VALUES (1,7,SHA2(?,256),'fixture',UNIX_TIMESTAMP()),(2,8,SHA2(?,256),'fixture',UNIX_TIMESTAMP())`, owner, other)
	const keyEnv = "ZEROHOME_CONNECTION_KEY_HEX"
	key := strings.Repeat("ab", 32)
	t.Setenv(keyEnv, key)
	input, err := store.NewDisabledConnection("tuya_cloud", "Home", map[string]any{"access_id": "account", "access_secret": "fixture-0123456789abcdef-extra", "endpoint": "eu", "tuya_uid": "user"})
	if err != nil {
		t.Fatal(err)
	}
	row, err := (store.Store{DB: db}).CreateDisabledConnection(ctx, store.Principal{UserID: 7, Role: "user"}, input, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE connections SET enabled=1 WHERE id=?`, row.ID)
	path := fmt.Sprintf("/v1/connections/%d", row.ID)
	calls, builds := 0, 0
	factory := func() tuyaTransport {
		builds++
		return tuyaTransport{"openapi.tuyaeu.com": motionRoundTrip(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.Method != "GET" || r.URL.Scheme != "https" || r.Header.Get("client_id") != "account" || r.Header.Get("sign") == "" {
				t.Fatal("unexpected provider request")
			}
			var result string
			switch r.URL.Path {
			case "/v1.0/token":
				result = `{"access_token":"synthetic-token"}`
			case "/v1.0/users/user/devices":
				result = `[{"id":"Dev","uid":"user","category":"kg","name":"Lamp"}]`
			case "/v1.0/devices/Dev/specifications":
				result = `{"functions":[{"code":"switch_1","type":"Boolean"}]}`
			case "/v1.0/devices/Dev/status":
				result = `[{"code":"switch_1","value":true}]`
			default:
				t.Fatal("unexpected provider path")
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"success":true,"result":` + result + `}`))}, nil
		})}
	}
	for _, tc := range []struct {
		name, mode, key string
		status          int
	}{
		{"default", "", key, 404}, {"missing", "standalone-v1", "", 0}, {"invalid", "standalone-v1", strings.Repeat("xx", 32), 0}, {"wrong", "standalone-v1", strings.Repeat("cd", 32), 503}, {"enabled", "standalone-v1", key, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tuyaSyncEnv, tc.mode)
			t.Setenv(keyEnv, tc.key)
			builds, calls = 0, 0
			h, _, _, closeService, err := configureWithTuyaTransport(ctx, "", cfg.FormatDSN(), nil, nil, factory)
			if closeService != nil {
				defer closeService()
			}
			if tc.status == 0 {
				if err != store.ErrConnectionKeyUnavailable || builds != 0 || h != nil {
					t.Fatal("invalid key was not rejected before transport construction")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if (builds == 1) != (tc.mode != "") || calls != 0 {
				t.Fatal("unexpected transport setup or startup sync")
			}
			request := func(method, url, token string, want int) {
				t.Helper()
				r := httptest.NewRequestWithContext(ctx, method, url, nil)
				r.Header.Set("User-Agent", "fixture")
				r.Header.Set("Authorization", "Bearer "+token)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != want {
					t.Fatalf("%s: got %d want %d", method, w.Code, want)
				}
				for _, secret := range []string{"fixture-0123456789abcdef-extra", "synthetic-token", "aes256gcm_v1", key, owner, other} {
					if strings.Contains(w.Body.String(), secret) {
						t.Fatal("secret in HTTP response")
					}
				}
			}
			request("GET", path, owner, 200)
			request("POST", path+"/sync", other, 404)
			if calls != 0 {
				t.Fatal("non-owner reached provider")
			}
			request("POST", path+"/sync", owner, tc.status)
			var revision, count int
			if err := db.QueryRowContext(ctx, `SELECT sync_revision,(SELECT COUNT(*) FROM switches WHERE owner=7 AND connection_id=? AND external_id='Dev' AND is_main=1 AND state=1) FROM connections WHERE id=?`, row.ID, row.ID).Scan(&revision, &count); err != nil {
				t.Fatal(err)
			}
			if tc.status == 200 {
				if calls != 4 || revision != 1 || count != 1 {
					t.Fatalf("calls=%d revision=%d inventory=%d", calls, revision, count)
				}
			} else if calls != 0 || revision != 0 || count != 0 {
				t.Fatal("refused sync had side effects")
			}
		})
	}
}
