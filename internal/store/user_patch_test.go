package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func patchUserRow(id int64, push, meta driver.Value) step {
	return step{kind: "query", query: lockPatchUser, args: []any{id}, data: [][]driver.Value{userReadRow(id, push, meta)}}
}

func TestPatchUserProfilePrivilegesAndNulls(t *testing.T) {
	ctx, now := context.Background(), time.Unix(42, 0)
	name, admin, flag, local := "New", "admin", int64(0), false
	patch := UserPatch{ID: 7, Name: &name, Role: &admin, AllowRecordSet: true,
		AllowTuyaLocal: &flag, LocalConnectionsAllowed: &local, MotionDetectionAllowed: &flag}
	t.Run("non-admin strips every privileged field including null", func(t *testing.T) {
		s := testStore(t, step{kind: "begin"}, patchUserRow(7, nil, nil), step{
			kind: "exec", query: `UPDATE users SET name = ?, updated_at = ? WHERE id = ?`, args: []any{name, now.Unix(), int64(7)}, affected: 1,
		}, step{kind: "commit"})
		got, err := s.PatchUserProfiles(ctx, Principal{UserID: 7, Role: "user"}, []UserPatch{patch}, false, now)
		if err != nil || len(got) != 1 || got[0].Err != nil || !got[0].Changed {
			t.Fatalf("results: %#v; %v", got, err)
		}
		u := got[0].Profile
		if u.Role != "user" || u.Name != name || !u.LocalConnectionsAllowed || u.MotionDetectionAllowed != 1 || u.AllowTuyaLocal != 1 || u.UpdatedAt != 42 {
			t.Fatalf("profile: %#v", u)
		}
		if want := []string{"role", "allow_record", "allow_tuya_local", "local_connections_allowed", "motion_detection_allowed"}; !reflect.DeepEqual(got[0].Ignored, want) {
			t.Fatalf("ignored: %v", got[0].Ignored)
		}
	})
	t.Run("explicit zero writes SQL NULL without changing response", func(t *testing.T) {
		row := patchUserRow(7, nil, nil)
		row.data[0][5] = nil
		s := testStore(t, step{kind: "begin"}, row, step{
			kind: "exec", query: `UPDATE users SET allow_record = ? WHERE id = ?`, args: []any{flag, int64(7)}, affected: 1,
		}, step{kind: "commit"})
		got, err := s.PatchUserProfiles(ctx, Principal{UserID: 1, Role: "admin"}, []UserPatch{{ID: 7, AllowRecord: &flag, AllowTuyaLocalSet: true}}, false, now)
		if err != nil || len(got) != 1 || got[0].Err != nil || got[0].Changed || got[0].Profile.UpdatedAt != 20 {
			t.Fatalf("results: %#v; %v", got, err)
		}
	})
	t.Run("push clear writes both fields", func(t *testing.T) {
		s := testStore(t, step{kind: "begin"}, patchUserRow(7, "telegram", []byte(`{"telegram":{"telegram_id":1,"bot_token":"t"}}`)), step{
			kind: "exec", query: `UPDATE users SET push = ?, push_metadata = ?, updated_at = ? WHERE id = ?`, args: []any{nil, "null", now.Unix(), int64(7)}, affected: 1,
		}, step{kind: "commit"})
		got, err := s.PatchUserProfiles(ctx, Principal{UserID: 7}, []UserPatch{{ID: 7, PushSet: true}}, false, now)
		if err != nil || len(got) != 1 || got[0].Err != nil || !got[0].Changed || got[0].Profile.Push != nil || got[0].Profile.PushMetadata != nil {
			t.Fatalf("results: %#v; %v", got, err)
		}
	})
}

func TestPatchUserProfilesAtomicAndPartial(t *testing.T) {
	ctx, now := context.Background(), time.Unix(42, 0)
	name, email := "New", "taken@example.com"
	patches := []UserPatch{{ID: 7, Name: &name}, {ID: 8, Email: &email}, {ID: 9}}
	admin := Principal{UserID: 1, Role: "admin"}
	updateName := step{kind: "exec", query: `UPDATE users SET name = ?, updated_at = ? WHERE id = ?`, args: []any{name, now.Unix(), int64(7)}, affected: 1}
	updateEmail := step{kind: "exec", query: `UPDATE users SET email = ?, updated_at = ? WHERE id = ?`, args: []any{email, now.Unix(), int64(8)}, err: &mysql.MySQLError{Number: 1062}}
	begin, commit, rollback := step{kind: "begin"}, step{kind: "commit"}, step{kind: "rollback"}
	for _, tc := range []struct {
		name    string
		partial bool
		want    []error
		steps   []step
	}{
		{"atomic conflict", false, []error{nil, ErrEmailTaken}, []step{begin, patchUserRow(7, nil, nil), updateName, patchUserRow(8, nil, nil), updateEmail, rollback}},
		{"partial conflict and missing", true, []error{nil, ErrEmailTaken, ErrUserNotFound}, []step{begin, patchUserRow(7, nil, nil), updateName, commit, begin, patchUserRow(8, nil, nil), updateEmail, rollback, begin, {kind: "query", query: lockPatchUser, args: []any{int64(9)}}, rollback}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := testStore(t, tc.steps...).PatchUserProfiles(ctx, admin, patches, tc.partial, now)
			if err != nil || len(got) != len(tc.want) {
				t.Fatalf("results: %#v; %v", got, err)
			}
			for i, item := range got {
				if !errors.Is(item.Err, tc.want[i]) {
					t.Errorf("item %d: %v, want %v", i, item.Err, tc.want[i])
				}
			}
		})
	}
	t.Run("foreign profile fails without lookup and rolls back earlier writes", func(t *testing.T) {
		s := testStore(t, begin, patchUserRow(7, nil, nil), updateName, rollback)
		got, err := s.PatchUserProfiles(ctx, Principal{UserID: 7}, patches, false, now)
		if err != nil || len(got) != 2 || !errors.Is(got[1].Err, ErrForbidden) {
			t.Fatalf("results: %#v; %v", got, err)
		}
	})
}

func TestPatchUserGrantConflictRollsBack(t *testing.T) {
	email := "new@example.test"
	const old = "test@example.invalid"
	s := testStore(t, step{kind: "begin"}, patchUserRow(7, nil, nil),
		step{kind: "exec", query: `UPDATE users SET email = ?, updated_at = ? WHERE id = ?`, args: []any{email, int64(42), int64(7)}, affected: 1},
		step{kind: "query", query: directGrantEmailQuery, args: []any{old, email, true, old, email}, data: [][]driver.Value{{int64(1)}}},
		step{kind: "rollback"})
	got, err := s.PatchUserProfiles(t.Context(), Principal{UserID: 7}, []UserPatch{{ID: 7, Email: &email}}, false, time.Unix(42, 0))
	if err != nil || len(got) != 1 || got[0].Err != ErrEmailTaken || got[0].Changed {
		t.Fatalf("grant conflict: %+v, %v", got, err)
	}
}
