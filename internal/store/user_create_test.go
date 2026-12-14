package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Extend the scripted SQL driver with generated IDs and a hash assertion.
type createUserScript struct {
	*script
	hashes []string
}

func (s *createUserScript) Connect(context.Context) (driver.Conn, error) { return s, nil }

func (s *createUserScript) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s.t.Helper()
	if len(args) != 8 {
		s.t.Fatalf("unexpected number of INSERT arguments: %d", len(args))
	}
	hash, ok := args[3].Value.(string)
	if _, valid := parsePasswordHash(hash); !ok || !valid {
		s.t.Fatal("user password was not bound as an Argon2 hash")
	}
	s.hashes = append(s.hashes, hash)
	args[3].Value = "validated hash"
	step := s.next("exec", query, args)
	return createdUserID(step.affected), step.err
}

type createdUserID int64

func (id createdUserID) LastInsertId() (int64, error) { return int64(id), nil }
func (id createdUserID) RowsAffected() (int64, error) { return 1, nil }

func TestCreateUsersTransactions(t *testing.T) {
	now := time.Unix(1_700_000_000, 99)
	admin := Principal{UserID: 1, Role: "admin"}
	const password = " пароль with spaces "
	first := NewUser{Name: "First", Surname: "Last", Email: "New@Example.com", Password: password}
	second := NewUser{Name: "Other", Surname: "Person", Email: "NEW@example.COM", Password: password, Role: "admin", LocalConnectionsAllowed: true}
	third := second
	third.Email = "Third@example.com"
	ins := func(u NewUser, role string, id int64, err error) step {
		email := "new@example.com"
		if u.Email == third.Email {
			email = "third@example.com"
		}
		return step{kind: "exec", query: insertCreatedUser, affected: id, err: err, args: []any{
			u.Name, u.Surname, email, "validated hash", role, u.LocalConnectionsAllowed, now.Unix(), now.Unix(),
		}}
	}
	guard := func(email string) step {
		return step{kind: "query", query: directGrantEmailQuery, args: []any{email, email, true, email, email}}
	}
	duplicate := &mysql.MySQLError{Number: 1062}
	for _, tc := range []struct {
		name    string
		partial bool
		inputs  []NewUser
		steps   []step
	}{
		{"atomic success", false, []NewUser{first, third}, []step{{kind: "begin"}, ins(first, "user", 20, nil), guard("new@example.com"), ins(third, "admin", 21, nil), guard("third@example.com"), {kind: "commit"}}},
		{"atomic rollback on duplicate", false, []NewUser{first, second}, []step{{kind: "begin"}, ins(first, "user", 20, nil), guard("new@example.com"), ins(second, "admin", 0, duplicate), {kind: "rollback"}}},
		{"partial commits around duplicate", true, []NewUser{first, second, third}, []step{
			{kind: "begin"}, ins(first, "user", 20, nil), guard("new@example.com"), {kind: "commit"},
			{kind: "begin"}, ins(second, "admin", 0, duplicate), {kind: "rollback"},
			{kind: "begin"}, ins(third, "admin", 21, nil), guard("third@example.com"), {kind: "commit"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := &createUserScript{script: &script{t: t, steps: tc.steps}}
			db := sql.OpenDB(script)
			defer db.Close()
			rows, err := (Store{DB: db}).CreateUsers(context.Background(), admin, tc.inputs, tc.partial, now)
			if len(script.steps) != 0 {
				t.Fatalf("unconsumed SQL script: %v", script.steps)
			}
			if tc.inputs[1].Email == second.Email && !tc.partial {
				var conflict *UserEmailConflict
				if rows != nil || !errors.Is(err, ErrEmailTaken) || !errors.As(err, &conflict) || conflict.Email != "new@example.com" {
					t.Fatalf("unexpected atomic conflict: %#v, %v", rows, err)
				}
				return
			}
			if err != nil || len(rows) != len(tc.inputs) {
				t.Fatalf("unexpected create results: %#v, %v", rows, err)
			}
			start := rows[0].User
			end := rows[len(rows)-1].User
			if start.ID != 20 || start.Email != "new@example.com" || start.Role != "user" || start.LocalConnectionsAllowed ||
				end.ID != 21 || end.Role != "admin" || !end.LocalConnectionsAllowed || end.AddedAt != now.Unix() || end.UpdatedAt != now.Unix() {
				t.Fatalf("unexpected profiles: %#v, %#v", start, end)
			}
			if tc.partial && (rows[1].Err == nil || rows[1].Err.Email != "new@example.com") {
				t.Fatalf("unexpected partial conflict: %#v", rows[1])
			}
			if tc.name == "atomic success" {
				p, ok := parsePasswordHash(script.hashes[0])
				if !ok || !p.matches(password) || script.hashes[0] == script.hashes[1] {
					t.Fatal("created users must have individually salted hashes of their unchanged passwords")
				}
			}
		})
	}
}

func TestCreateUsersRejectsNonAdmin(t *testing.T) {
	for _, p := range []Principal{{Role: "admin"}, {UserID: 1, Role: "user"}} {
		if _, err := (Store{}).CreateUsers(context.Background(), p, nil, false, time.Time{}); err != ErrForbidden {
			t.Fatalf("expected auth check before validation and database access, got %v", err)
		}
	}
}
