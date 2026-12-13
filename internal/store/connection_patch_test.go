package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPatchConnectionTransaction(t *testing.T) {
	owner := Principal{UserID: 7, Role: "user"}
	admin := Principal{UserID: 8, Role: "admin"}
	const id int64 = 10
	now := time.Unix(60, 0)
	name := "  Café 東京  "
	failure := errors.New("write failed")
	for _, tc := range []struct {
		label   string
		p       Principal
		current string
		patch   ConnectionPatch
		changed bool
		failure string
	}{
		{"owner rename", owner, "Old", ConnectionPatch{Name: &name}, true, ""},
		{"admin rename", admin, "Old", ConnectionPatch{Name: &name}, true, ""},
		{"empty patch", owner, "Old", ConnectionPatch{}, false, ""},
		{"same name", owner, name, ConnectionPatch{Name: &name}, false, ""},
		{"write rollback", owner, "Old", ConnectionPatch{Name: &name}, false, "exec"},
		{"read rollback", owner, "Old", ConnectionPatch{Name: &name}, false, "query"},
		{"failed commit", owner, "Old", ConnectionPatch{Name: &name}, false, "commit"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			steps := []step{{kind: "begin"}, connectionPatchLockFixture(tc.p, id, []driver.Value{owner.UserID, tc.current})}
			wantName, wantTime := tc.current, int64(20)
			if tc.patch.Name != nil && tc.current != *tc.patch.Name {
				wantName, wantTime = *tc.patch.Name, now.Unix()
				update := step{kind: "exec", query: `UPDATE connections SET name = ?, updated_at = ? WHERE id = ?`, args: []any{wantName, wantTime, id}, affected: 1}
				if tc.failure == "exec" {
					update.err = failure
				}
				steps = append(steps, update)
			}
			if tc.failure != "exec" {
				projection, args := connectionProjection(tc.p)
				read := step{kind: "query", query: projection + ` FROM connections AS c WHERE c.id = ?`, args: append(args, id), data: [][]driver.Value{{
					id, owner.UserID, "tuya_cloud", wantName, int64(0), "ok", int64(31), int64(32), int64(10), wantTime,
					[]byte(`{"access_id":"public-id","access_secret":"private-secret"}`), "provider detail",
				}}}
				if tc.failure == "query" {
					read.err = failure
				}
				steps = append(steps, read)
			}
			var wantErr error
			switch tc.failure {
			case "exec", "query":
				wantErr = failure
				steps = append(steps, step{kind: "rollback"})
			case "commit":
				wantErr = failure
				steps = append(steps, step{kind: "commit", err: failure})
			default:
				steps = append(steps, step{kind: "commit"})
			}
			s := testStore(t, steps...)
			row, changed, err := s.PatchConnection(context.Background(), tc.p, id, tc.patch, now)
			if !errors.Is(err, wantErr) || changed != tc.changed {
				t.Fatalf("changed=%v, error=%v", changed, err)
			}
			if wantErr != nil {
				if row.ID != 0 {
					t.Fatal("returned uncommitted metadata")
				}
				return
			}
			if row.ID != id || row.UID != owner.UserID || row.Name != wantName || row.UpdatedAt != wantTime || row.Enabled != 0 ||
				row.Status != "ok" || row.AddedAt != 10 || row.LastCheckedAt == nil || *row.LastCheckedAt != 31 || row.LastSyncedAt == nil || *row.LastSyncedAt != 32 ||
				row.LastSyncError == nil || *row.LastSyncError != "provider detail" || row.Meta["access_secret"] != nil || string(row.Meta["access_id"]) != `"public-id"` {
				t.Fatalf("unexpected metadata projection: %#v", row)
			}
		})
	}
}

func TestPatchConnectionScope(t *testing.T) {
	guest := Principal{UserID: 8, Role: "user"}
	name := "new name"
	for _, tc := range []struct {
		label string
		data  []driver.Value
		want  error
	}{
		{"enabled accepted invitation does not confer write access", []driver.Value{int64(7), "Old"}, ErrConnectionNotManageable},
		{"missing or invisible", nil, ErrConnectionNotFound},
	} {
		t.Run(tc.label, func(t *testing.T) {
			s := testStore(t, step{kind: "begin"}, connectionPatchLockFixture(guest, 10, tc.data), step{kind: "rollback"})
			row, changed, err := s.PatchConnection(context.Background(), guest, 10, ConnectionPatch{Name: &name}, time.Time{})
			if row.ID != 0 || changed || !errors.Is(err, tc.want) {
				t.Fatalf("unexpected result %d, %v, %v", row.ID, changed, err)
			}
		})
	}
	for _, p := range []Principal{{Role: "admin"}, {UserID: 7, Role: "Admin"}, {UserID: 7, Role: "guest"}} {
		if _, _, err := (Store{}).PatchConnection(context.Background(), p, 10, ConnectionPatch{}, time.Time{}); !errors.Is(err, ErrForbidden) {
			t.Fatalf("invalid principal %+v: %v", p, err)
		}
	}
	for _, invalid := range []string{"", strings.Repeat("界", 256), "\xff"} {
		if _, _, err := (Store{}).PatchConnection(context.Background(), guest, 10, ConnectionPatch{Name: &invalid}, time.Time{}); !errors.Is(err, ErrInvalidConnectionPatch) {
			t.Fatalf("invalid name was accepted: %v", err)
		}
	}
}

func connectionPatchLockFixture(p Principal, id int64, row []driver.Value) step {
	query := `SELECT c.uid, c.name FROM connections AS c WHERE 1 = 1 AND c.id = ? FOR UPDATE`
	args := []any{id}
	if p.Role != "admin" {
		query = `SELECT c.uid, c.name FROM connections AS c WHERE (c.uid = ? OR (c.enabled = 1 AND EXISTS (
		SELECT 1 FROM invitations AS i WHERE i.device_type = 'connections'
		AND i.device_id = c.id AND i.status = 'accepted' AND i.recipient_id = ?
	))) AND c.id = ? FOR UPDATE`
		args = []any{p.UserID, p.UserID, id}
	}
	lock := step{kind: "query", query: query, args: args}
	if row != nil {
		lock.data = [][]driver.Value{row}
	}
	return lock
}
