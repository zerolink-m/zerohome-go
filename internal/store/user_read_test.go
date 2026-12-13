package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
)

const testUserReadSQL = `SELECT id, name, surname, email, role, COALESCE(allow_record, 0), COALESCE(allow_tuya_local, 0), ` +
	`local_connections_allowed, motion_detection_allowed, push, push_metadata, added_at, updated_at FROM users WHERE id IN `

func userReadRow(id int64, push, meta driver.Value) []driver.Value {
	return []driver.Value{id, "Test", "User", "test@example.invalid", "user", int64(0), int64(1), int64(1), int64(1), push, meta, int64(10), int64(20)}
}

func TestGetUserProfilesProjectionAndOrder(t *testing.T) {
	s := testStore(t, step{
		kind: "query", query: testUserReadSQL + `(?, ?, ?)`, args: []any{int64(5), int64(99), int64(2)},
		data: [][]driver.Value{
			userReadRow(2, nil, nil),
			userReadRow(5, "telegram", []byte(`{"telegram":{"bot_token":"example","telegram_id":9223372036854775807}}`)),
		},
	})
	got, err := s.GetUserProfiles(context.Background(), Principal{UserID: 1, Role: "admin"}, []int64{5, 99, 2})
	if err != nil || len(got) != 2 || got[0].ID != 5 || got[1].ID != 2 {
		t.Fatalf("got %#v, %v; want [5,2]", got, err)
	}
	if u := got[0]; u.Push == nil || *u.Push != "telegram" || u.PushMetadata == nil || u.PushMetadata.Telegram == nil ||
		*u.PushMetadata.Telegram != (UserTelegramPush{BotToken: "example", TelegramID: 9223372036854775807}) {
		t.Fatalf("unexpected push fields: %#v", u)
	}
	if u := got[1]; u.Push != nil || u.PushMetadata != nil || u.AllowRecord != 0 || u.AllowTuyaLocal != 1 ||
		!u.LocalConnectionsAllowed || u.MotionDetectionAllowed != 1 || u.AddedAt != 10 || u.UpdatedAt != 20 {
		t.Fatalf("unexpected legacy profile fields: %#v", u)
	}
}

func TestGetUserProfilesErrors(t *testing.T) {
	ctx := context.Background()
	p := Principal{UserID: 5, Role: "user"}
	s := testStore(t)
	if _, err := s.GetUserProfiles(ctx, p, []int64{5, 9}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("mixed self and foreign IDs should fail without a query: %v", err)
	}
	if _, err := s.GetUserProfiles(ctx, Principal{Role: "admin"}, []int64{5}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous admin should fail without a query: %v", err)
	}
	if _, err := s.GetUserProfiles(ctx, p, nil); err == nil {
		t.Fatal("empty query should fail")
	}
	s = testStore(t, step{kind: "query", query: testUserReadSQL + `(?)`, args: []any{int64(5)}})
	if rows, err := s.GetUserProfiles(ctx, p, []int64{5}); err != nil || len(rows) != 0 {
		t.Fatalf("missing profile: %#v, %v", rows, err)
	}
	s = testStore(t, step{kind: "query", query: testUserReadSQL + `(?)`, args: []any{int64(5)}, data: [][]driver.Value{
		userReadRow(5, "telegram", []byte(`{"password":"unexpected"}`)),
	}})
	if rows, err := s.GetUserProfiles(ctx, p, []int64{5}); err == nil || rows != nil {
		t.Fatal("unknown nested fields should fail closed")
	}
}
