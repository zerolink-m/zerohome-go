package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"net/url"
	"reflect"
	"testing"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func parseUserList(t *testing.T, params url.Values) listquery.Query {
	t.Helper()
	q, err := listquery.ParseUsers(params)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.ResolveUserSearch(); err != nil {
		t.Fatal(err)
	}
	return q
}

func TestListUserProfilesSQL(t *testing.T) {
	const selectPage = `SELECT ` + userProfileColumns + ` FROM users`
	profile := []driver.Value{int64(7), "A", "B", "a@example.invalid", "user", int64(0), int64(1), true, int64(1), "telegram",
		[]byte(`{"telegram":{"bot_token":"fixture","telegram_id":42}}`), int64(8), int64(9)}
	ctx := context.Background()
	t.Run("non-admin WHERE scopes both count and page", func(t *testing.T) {
		q := parseUserList(t, url.Values{
			"sort_by": {"surname,id"}, "search": {`%_\=,７`},
			"search_column": {"email,id"}, "search_method": {"ends,exactly"},
		})
		const where = ` WHERE id = ? AND email LIKE ? ESCAPE '=' AND id = ?`
		args := []any{int64(7), `%=%=_\==`, int64(7)}
		s := testStore(t,
			step{kind: "begin"},
			step{kind: "query", query: `SELECT COUNT(*) FROM users` + where, args: args, data: [][]driver.Value{{int64(1)}}},
			step{kind: "query", query: selectPage + where + ` ORDER BY surname ASC, id ASC LIMIT ? OFFSET ?`,
				args: append(args, int64(25), int64(0)), data: [][]driver.Value{profile}},
			step{kind: "commit"},
		)
		got, total, err := s.ListUserProfiles(ctx, Principal{UserID: 7, Role: "user"}, q)
		push := "telegram"
		want := []UserProfile{{ID: 7, Name: "A", Surname: "B", Email: "a@example.invalid", Role: "user", AllowTuyaLocal: 1,
			LocalConnectionsAllowed: true, MotionDetectionAllowed: 1, Push: &push, PushMetadata: &UserPushMetadata{Telegram: &UserTelegramPush{BotToken: "fixture", TelegramID: 42}},
			AddedAt: 8, UpdatedAt: 9}}
		if err != nil || total != 1 || !reflect.DeepEqual(got, want) {
			t.Fatalf("got %#v, total %d, err %v; want %#v, total 1", got, total, err, want)
		}
	})
	t.Run("admin can search the whole collection with bound operands", func(t *testing.T) {
		q := parseUserList(t, url.Values{
			"limit": {"1"}, "offset": {"2"}, "sort_by": {"role,surname"}, "order": {"DESC,asc"},
			"search": {`'x'' OR 1=1 --',9`}, "search_column": {"name,updated_at"}, "search_method": {"equals,starts"},
		})
		const where = ` WHERE name = ? AND CAST(updated_at AS CHAR) LIKE ? ESCAPE '='`
		args := []any{"x' OR 1=1 --", "9%"}
		s := testStore(t,
			step{kind: "begin"},
			step{kind: "query", query: `SELECT COUNT(*) FROM users` + where, args: args, data: [][]driver.Value{{int64(5)}}},
			step{kind: "query", query: selectPage + where + ` ORDER BY role DESC, surname ASC, id ASC LIMIT ? OFFSET ?`,
				args: append(args, int64(1), int64(2)), data: [][]driver.Value{profile}},
			step{kind: "commit"},
		)
		got, total, err := s.ListUserProfiles(ctx, Principal{UserID: 10, Role: "admin"}, q)
		if err != nil || total != 5 || len(got) != 1 || got[0].ID != 7 {
			t.Fatalf("got %#v, total %d, err %v; want [7], total 5", got, total, err)
		}
	})
	t.Run("search for foreign ID yields neither rows nor total", func(t *testing.T) {
		q := parseUserList(t, url.Values{"search": {"8"}, "search_column": {"id"}, "search_method": {"equals"}})
		s := testStore(t,
			step{kind: "begin"},
			step{kind: "query", query: `SELECT COUNT(*) FROM users WHERE id = ? AND id = ?`, args: []any{int64(7), int64(8)}, data: [][]driver.Value{{int64(0)}}},
			step{kind: "commit"},
		)
		got, total, err := s.ListUserProfiles(ctx, Principal{UserID: 7, Role: "user"}, q)
		if err != nil || total != 0 || got == nil || len(got) != 0 {
			t.Fatalf("got %#v, total %d, err %v; want [], total 0", got, total, err)
		}
	})
	t.Run("empty page retains scoped total", func(t *testing.T) {
		q := parseUserList(t, url.Values{"offset": {"1"}})
		s := testStore(t,
			step{kind: "begin"},
			step{kind: "query", query: `SELECT COUNT(*) FROM users WHERE id = ?`, args: []any{int64(7)}, data: [][]driver.Value{{int64(1)}}},
			step{kind: "commit"},
		)
		got, total, err := s.ListUserProfiles(ctx, Principal{UserID: 7, Role: "user"}, q)
		if err != nil || total != 1 || got == nil || len(got) != 0 {
			t.Fatalf("got %#v, total %d, err %v; want [], total 1", got, total, err)
		}
	})
}

func TestListUserProfilesValidatesBeforeDB(t *testing.T) {
	admin := Principal{UserID: 7, Role: "admin"}
	for _, tc := range []struct {
		name string
		p    Principal
		q    listquery.Query
		want error
	}{
		{"anonymous admin", Principal{Role: "admin"}, listquery.Query{Limit: 25}, ErrForbidden},
		{"no limit", admin, listquery.Query{}, ErrInvalidPage},
		{"large limit", admin, listquery.Query{Limit: 256}, ErrLimitTooLarge},
		{"invalid offset", admin, listquery.Query{Limit: 25, Offset: -1}, ErrInvalidPage},
		{"secret sort field", admin, listquery.Query{Limit: 25, Sort: []filtering.SortTerm{{Field: "password"}}}, ErrInvalidSort},
		{"secret search field", admin, listquery.Query{Limit: 25, Search: []listquery.SearchTerm{{Field: "password", Method: "include", Value: "test"}}}, ErrInvalidSearch},
		{"numeric equality must be typed", admin, listquery.Query{Limit: 25, Search: []listquery.SearchTerm{{Field: "id", Method: "equals", Value: "test"}}}, ErrInvalidSearch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := (Store{}).ListUserProfiles(context.Background(), tc.p, tc.q)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}
}
