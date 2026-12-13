package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"testing"
	"time"
)

func sessionItemPreparation(uid, cutoff int64) []step {
	return []step{
		{kind: "exec", query: `DELETE FROM sessions WHERE uid = ? AND last_seen <= ?`, args: []any{uid, cutoff}, affected: 1},
		{kind: "query", query: `SELECT 1 FROM users WHERE id = ?`, args: []any{uid}, data: [][]driver.Value{{int64(1)}}},
	}
}

func TestGetSessionItemsOrderedAndScoped(t *testing.T) {
	now := time.Unix(3_000_000, 0)
	uid, cutoff := int64(11), idleCutoff(now)
	row := func(id int64) []driver.Value {
		return []driver.Value{id, uid, "Agent", "::1", int64(10), cutoff + 1, int64(1), int64(2)}
	}
	s := testStore(t, append(sessionItemPreparation(uid, cutoff), step{
		kind: "query", query: `SELECT id, uid, ua, ip, last_login, last_seen, added_at, updated_at FROM sessions` +
			` WHERE uid = ? AND last_seen > ? AND id IN (?, ?, ?)`,
		args: []any{uid, cutoff, int64(7), int64(99), int64(3)}, data: [][]driver.Value{row(3), row(7)},
	})...)
	got, err := s.GetSessionItems(context.Background(), Principal{UserID: 2, Role: "admin"}, uid, []int64{7, 99, 3, 7}, now)
	if err != nil || len(got) != 2 || got[0].ID != 7 || got[1].ID != 3 || got[0].UID != uid {
		t.Fatalf("got %#v, %v; want [7,3] for user %d", got, err, uid)
	}
}

func TestSessionItemsCheckPrincipalAndUser(t *testing.T) {
	ctx, now := context.Background(), time.Unix(3_000_000, 0)
	p := Principal{UserID: 11, Role: "user"}
	if _, err := (Store{}).GetSessionItems(ctx, p, 12, []int64{1}, now); !errors.Is(err, ErrForbidden) {
		t.Fatalf("nonowner read: %v", err)
	}
	if _, _, err := (Store{}).DeleteSessionItems(ctx, Principal{Role: "admin"}, 12, []int64{1}, true, now); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous admin delete: %v", err)
	}
	if _, _, err := (Store{}).DeleteSessionItems(ctx, p, 11, nil, false, now); !errors.Is(err, ErrInvalidSessionIDs) {
		t.Fatalf("empty delete: %v", err)
	}
	steps := sessionItemPreparation(12, idleCutoff(now))
	steps[1].data = nil
	s := testStore(t, steps...)
	if _, _, err := s.DeleteSessionItems(ctx, Principal{UserID: 11, Role: "admin"}, 12, []int64{1}, false, now); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("missing delete owner: %v", err)
	}
}

func TestDeleteSessionItemsTransactions(t *testing.T) {
	ctx, now := context.Background(), time.Unix(3_000_000, 0)
	uid, cutoff := int64(11), idleCutoff(now)
	del := func(id, affected int64) step {
		return step{kind: "exec", query: `DELETE FROM sessions WHERE uid = ? AND last_seen > ? AND id = ?`, args: []any{uid, cutoff, id}, affected: affected}
	}
	dbErr := errors.New("test write failed")
	fail := del(10, 0)
	fail.err = dbErr
	for _, tc := range []struct {
		name             string
		ids              []int64
		partial          bool
		steps            []step
		deleted, missing []int64
		wantErr          error
	}{
		{"atomic rollback at first miss", []int64{7, 99, 3}, false, []step{del(7, 1), del(99, 0), {kind: "rollback"}}, nil, []int64{99}, nil},
		{"partial in input order", []int64{7, 99, 3, 7, 2}, true, []step{del(7, 1), del(99, 0), del(3, 1), del(2, 0), {kind: "commit"}}, []int64{7, 3}, []int64{99, 2}, nil},
		{"all missing", []int64{99, 2}, true, []step{del(99, 0), del(2, 0), {kind: "rollback"}}, nil, []int64{99, 2}, nil},
		{"atomic success", []int64{7, 3}, false, []step{del(7, 1), del(3, 1), {kind: "commit"}}, []int64{7, 3}, nil, nil},
		{"database error rolls back partial", []int64{7, 10}, true, []step{del(7, 1), fail, {kind: "rollback"}}, nil, nil, dbErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := append(sessionItemPreparation(uid, cutoff), step{kind: "begin"})
			s := testStore(t, append(steps, tc.steps...)...)
			deleted, missing, err := s.DeleteSessionItems(ctx, Principal{UserID: uid, Role: "user"}, uid, tc.ids, tc.partial, now)
			if !errors.Is(err, tc.wantErr) || !slices.Equal(deleted, tc.deleted) || !slices.Equal(missing, tc.missing) {
				t.Fatalf("deleted=%v missing=%v err=%v; want %v, %v, %v", deleted, missing, err, tc.deleted, tc.missing, tc.wantErr)
			}
		})
	}
}
