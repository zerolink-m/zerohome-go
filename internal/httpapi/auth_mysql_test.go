package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -run '^TestAccountPoolReopenMySQL$' -count=1 ./internal/httpapi
// Exercises ordinary handlers, not CLI startup, migrations or binary rollback.
func TestAccountPoolReopenMySQL(t *testing.T) {
	mysql := testmysql.Start(t)
	if _, err := mysql.Admin.ExecContext(t.Context(), `CREATE DATABASE accounts`); err != nil {
		t.Fatal(err)
	}
	db := mysql.Open(t, "accounts")
	ddl, err := os.ReadFile("../store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			if _, err := db.ExecContext(t.Context(), stmt); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Use the store auth lifecycle fixture without TEMPORARY so sessions outlive the pool.
	if _, err := db.ExecContext(t.Context(), `CREATE TABLE sessions (id INT AUTO_INCREMENT PRIMARY KEY, uid INT NOT NULL, ua VARCHAR(255) NOT NULL,
		ip VARCHAR(255) NOT NULL, last_login BIGINT NOT NULL, last_seen BIGINT NOT NULL,
		added_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, token_hash VARCHAR(64) UNIQUE,
		CHECK (ua <> 'bad UA')) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	h, err := NewWithAccounts("", store.Store{DB: db}, AuthConfig{})
	if err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = mysql.Open(t, "accounts")
		h, err = NewWithAccounts("", store.Store{DB: db}, AuthConfig{})
		if err != nil {
			t.Fatal(err)
		}
	}

	type data struct {
		Token    string
		User     store.UserProfile
		Sessions []store.Session
		Session  store.Session
	}
	request := func(method, path, token, ua, body string, status int, code string) data {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("User-Agent", ua)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var env struct {
			Code string
			Data json.RawMessage
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || w.Code != status || env.Code != code {
			t.Fatalf("%s %s: got %d/%s, want %d/%s", method, path, w.Code, env.Code, status, code)
		}
		if status >= 400 && string(env.Data) != "{}" {
			t.Fatalf("%s %s returned data on failure", method, path)
		}
		var result data
		if err := json.Unmarshal(env.Data, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	register := func(email, ua string) data {
		t.Helper()
		body := fmt.Sprintf(`{"data":{"user":{"name":"Test","surname":"User","email":%q,"password":"fixture-only"}}}`, email)
		result := request("POST", authPrefix+"register", "", ua, body, 201, "039")
		if result.User.ID <= 0 || result.Token == "" {
			t.Fatal("registration missing user ID or bearer")
		}
		return result
	}
	const me = "/v1/users/me"
	const email = "owner@example.com"
	owner := register(email, "Browser/1")
	other := register("other@example.com", "Other/1")
	uid := owner.User.ID
	if uid == other.User.ID {
		t.Fatal("registrations shared a user ID")
	}
	profile := fmt.Sprintf("/v1/users/%d", uid)
	sessions := profile + "/sessions"
	original := request("GET", sessions, owner.Token, "Browser/1", "", 200, "000").Sessions
	if len(original) != 1 || original[0].UID != uid || original[0].ID <= 0 {
		t.Fatal("expected one registration session")
	}
	sid := original[0].ID
	item := fmt.Sprintf("%s/%d", sessions, sid)
	login := request("POST", authPrefix+"login", "", "Browser/2", `{"data":{"credentials":{"email":"owner@example.com","password":"fixture-only"}}}`, 200, "014").Token
	if login == "" || login == owner.Token {
		t.Fatal("login did not issue a distinct bearer")
	}
	checkOwner := func(token, ua string) {
		t.Helper()
		user := request("GET", me, token, ua, "", 200, "000").User
		if user.ID != uid || user.Email != email || user.Role != "user" {
			t.Fatal("unexpected authenticated profile")
		}
	}
	checkOwner(login, "Browser/2")
	reopen()
	checkOwner(owner.Token, "Browser/1")
	checkOwner(login, "Browser/2")
	row := request("GET", item, owner.Token, "Browser/1", "", 200, "000").Session
	if row.ID != sid || row.UID != uid || row.UA != "Browser/1" {
		t.Fatal("original session changed across pool reopen")
	}
	request("GET", profile, other.Token, "Other/1", "", 403, "189")
	request("GET", sessions, other.Token, "Other/1", "", 403, "189")
	request("GET", fmt.Sprintf("/v1/users/%d/sessions/%d", other.User.ID, sid), other.Token, "Other/1", "", 404, "215")
	deleted := request("DELETE", item, login, "Browser/2", "", 200, "009").Session
	if deleted.ID != sid {
		t.Fatal("wrong session revoked")
	}
	request("GET", me, owner.Token, "Browser/1", "", 401, "167")
	reopen()
	request("GET", me, owner.Token, "Browser/1", "", 401, "167")
	request("GET", item, login, "Browser/2", "", 404, "215")
	checkOwner(login, "Browser/2")
	request("GET", me, login, "Wrong/1", "", 401, "167")
	reopen()
	request("GET", me, login, "Browser/2", "", 401, "167")
	if request("GET", me, other.Token, "Other/1", "", 200, "000").User.ID != other.User.ID {
		t.Fatal("unrelated account lost its session")
	}
}
