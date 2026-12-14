package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPatchSwitchTransaction(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	const id int64 = 10
	now := time.Unix(60, 0)
	name := "Renamed"
	lock := switchWriteLockFixture(p, id, []driver.Value{p.UserID, "user", "Switch", int64(1), int64(1)})
	projection, args := switchProjection(p)
	data := switchFixtureRow(id, p.UserID, 0, nil, int64(0), []byte(`{"untouched":true}`))
	data[2], data[3], data[11] = name, int64(0), now.Unix()
	read := step{kind: "query", query: projection + `sw.id = ?`, args: append(args, id), data: [][]driver.Value{data}}
	update := step{kind: "exec", query: `UPDATE switches SET name = ?, enabled = 0, notify = 0, updated_at = ? WHERE id = ?`, args: []any{name, now.Unix(), id}, affected: 1}
	failure := errors.New("write failed")
	badUpdate := update
	badUpdate.err = failure
	for _, tc := range []struct {
		name        string
		lock        step
		steps       []step
		wantChanged bool
		wantErr     error
	}{
		{"changed", lock, []step{update, read, {kind: "commit"}}, true, nil},
		{"unchanged", switchWriteLockFixture(p, id, []driver.Value{p.UserID, "user", name, int64(0), int64(0)}), []step{read, {kind: "commit"}}, false, nil},
		{"failed", lock, []step{badUpdate, {kind: "rollback"}}, false, failure},
		{"commit failed", lock, []step{update, read, {kind: "commit", err: failure}}, false, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, append([]step{{kind: "begin"}, tc.lock}, tc.steps...)...)
			row, changed, err := s.PatchSwitch(context.Background(), p, id, SwitchPatch{Name: &name, Disable: true, DisableNotification: true}, now)
			if !errors.Is(err, tc.wantErr) || changed != tc.wantChanged {
				t.Fatalf("changed=%v, error=%v", changed, err)
			}
			if tc.wantErr != nil {
				if row.ID != 0 {
					t.Fatal("returned uncommitted row")
				}
				return
			}
			if row.ID != id || row.Name != name || row.UpdatedAt != now.Unix() || row.Enabled != 0 || row.Notify == nil || *row.Notify != 0 || string(row.ControlMetadata) != `{"untouched":true}` || row.StateUpdatedAt != 6 || row.AddedAt != 4 {
				t.Fatal("unexpected metadata projection")
			}
		})
	}
}

func TestPatchSwitchOwnership(t *testing.T) {
	owner := Principal{UserID: 7, Role: "user"}
	guest := Principal{UserID: 8, Role: "user"}
	admin := Principal{UserID: 9, Role: "admin"}
	for _, tc := range []struct {
		name string
		p    Principal
		row  []driver.Value
		want error
	}{
		{"invited guest", guest, []driver.Value{owner.UserID, "user", "guest-visible", int64(1), int64(0)}, ErrSwitchNotManageable},
		{"no visibility", guest, nil, ErrSwitchNotFound},
		{"owner cannot edit auto", owner, []driver.Value{owner.UserID, "auto", "synced", int64(1), int64(0)}, ErrSwitchSynced},
		{"admin cannot edit auto", admin, []driver.Value{owner.UserID, "auto", "synced", int64(1), int64(0)}, ErrSwitchSynced},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, step{kind: "begin"}, switchWriteLockFixture(tc.p, 1, tc.row), step{kind: "rollback"})
			row, changed, err := s.PatchSwitch(context.Background(), tc.p, 1, SwitchPatch{}, time.Time{})
			if row.ID != 0 || changed || !errors.Is(err, tc.want) {
				t.Fatalf("unexpected result %d, %v, %v", row.ID, changed, err)
			}
		})
	}
	projection, args := switchProjection(admin)
	s := testStore(t,
		step{kind: "begin"},
		switchWriteLockFixture(admin, 1, []driver.Value{owner.UserID, "user", "Switch", int64(1), int64(0)}),
		step{kind: "query", query: projection + `sw.id = ?`, args: append(args, int64(1)), data: [][]driver.Value{switchFixtureRow(1, owner.UserID, 0, nil, int64(0), nil)}},
		step{kind: "commit"},
	)
	row, changed, err := s.PatchSwitch(context.Background(), admin, 1, SwitchPatch{}, time.Time{})
	if err != nil || changed || row.Owner != owner.UserID || string(row.ControlMetadata) != "null" {
		t.Fatalf("unexpected admin result %d, %v, %v", row.Owner, changed, err)
	}
	if _, _, err := (Store{}).PatchSwitch(context.Background(), Principal{UserID: owner.UserID, Role: "guest"}, 1, SwitchPatch{}, time.Time{}); !errors.Is(err, ErrForbidden) {
		t.Fatal("invalid role was not rejected")
	}
	invalidName := strings.Repeat("界", 256)
	if _, _, err := (Store{}).PatchSwitch(context.Background(), owner, 1, SwitchPatch{Name: &invalidName}, time.Time{}); !errors.Is(err, ErrInvalidSwitchPatch) {
		t.Fatal("invalid name was not rejected")
	}
}

func switchWriteLockFixture(p Principal, id int64, row []driver.Value) step {
	query := `SELECT sw.owner, sw.added_by, sw.name, sw.enabled, sw.notify FROM switches AS sw WHERE sw.id = ? AND ` + switchAvailability
	args := []any{id}
	if p.Role != "admin" {
		query += ` AND (sw.owner = ? OR (sw.enabled = 1 AND EXISTS (
			SELECT 1 FROM invitations AS i JOIN users AS u ON (i.recipient_id IS NULL OR i.recipient_id = u.id) AND CAST(LOWER(u.email) AS BINARY) = CAST(LOWER(i.email) AS BINARY)
			WHERE i.device_type = 'switches' AND i.device_id = sw.id AND i.status = 'accepted' AND u.id = ?
		)))`
		args = append(args, p.UserID, p.UserID)
	}
	lock := step{kind: "query", query: query + ` FOR UPDATE`, args: args}
	if row != nil {
		lock.data = [][]driver.Value{row}
	}
	return lock
}

func TestPatchSwitchesTransaction(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	now := time.Unix(60, 0)
	name := "New"
	edits := []SwitchEdit{{ID: 8, Patch: SwitchPatch{Name: &name}}, {ID: 3}, {ID: 9}, {ID: 1}}
	begin, rollback := step{kind: "begin"}, step{kind: "rollback"}
	lock := switchWriteLockFixture(p, 8, []driver.Value{p.UserID, "user", "Old", int64(1), int64(0)})
	update := step{kind: "exec", query: `UPDATE switches SET name = ?, updated_at = ? WHERE id = ?`, args: []any{name, now.Unix(), int64(8)}, affected: 1}
	missing := switchWriteLockFixture(p, 3, nil)
	guest := switchWriteLockFixture(p, 9, []driver.Value{int64(22), "user", "Guest", int64(1), int64(0)})
	synced := switchWriteLockFixture(p, 1, []driver.Value{p.UserID, "auto", "Synced", int64(1), int64(0)})
	projection, args := switchProjection(p)
	row := switchFixtureRow(8, p.UserID, 0, nil, int64(0), nil)
	row[2] = name
	read := step{kind: "query", query: projection + `sw.id = ?`, args: append(args, int64(8)), data: [][]driver.Value{row}}
	t.Run("atomic rollback", func(t *testing.T) {
		s := testStore(t, begin, lock, update, missing, rollback)
		rows, err := s.PatchSwitches(context.Background(), p, edits, false, now)
		if rows != nil || !errors.Is(err, ErrSwitchNotFound) {
			t.Fatalf("unexpected result %v %v", rows, err)
		}
	})
	t.Run("partial commit", func(t *testing.T) {
		s := testStore(t, begin, lock, update, missing, guest, synced, read, step{kind: "commit"})
		rows, err := s.PatchSwitches(context.Background(), p, edits, true, now)
		if err != nil || len(rows) != 4 || !rows[0].Changed || rows[0].Switch.Name != name || rows[1].Err != ErrSwitchNotFound || rows[2].Err != ErrSwitchNotManageable || rows[3].Err != ErrSwitchSynced {
			t.Fatalf("unexpected result %v %v", rows, err)
		}
	})
	t.Run("all failed rollback", func(t *testing.T) {
		s := testStore(t, begin, missing, guest, synced, rollback)
		rows, err := s.PatchSwitches(context.Background(), p, edits[1:], true, now)
		if err != nil || len(rows) != 3 || rows[0].Err != ErrSwitchNotFound || rows[1].Err != ErrSwitchNotManageable || rows[2].Err != ErrSwitchSynced {
			t.Fatalf("unexpected result %v %v", rows, err)
		}
	})
	t.Run("partial database error rolls back", func(t *testing.T) {
		failure := errors.New("read failed")
		badRead := read
		badRead.err = failure
		s := testStore(t, begin, lock, update, missing, guest, synced, badRead, rollback)
		rows, err := s.PatchSwitches(context.Background(), p, edits, true, now)
		if rows != nil || !errors.Is(err, failure) {
			t.Fatalf("unexpected result %v %v", rows, err)
		}
	})
}
