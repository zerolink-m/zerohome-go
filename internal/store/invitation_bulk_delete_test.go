package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"testing"
)

type invitationDeleteScript struct{ *script }

func (s *invitationDeleteScript) Connect(context.Context) (driver.Conn, error) { return s, nil }

func (s *invitationDeleteScript) BeginTx(_ context.Context, opt driver.TxOptions) (driver.Tx, error) {
	if opt.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) || opt.ReadOnly {
		s.t.Fatalf("unexpected invitation transaction options: %+v", opt)
	}
	return s, s.next("begin", "", nil).err
}

func testInvitationDeleteStore(t *testing.T, steps ...step) Store {
	s := &invitationDeleteScript{&script{t: t, steps: steps}}
	db := sql.OpenDB(s)
	t.Cleanup(func() {
		_ = db.Close()
		if len(s.steps) != 0 {
			t.Errorf("unconsumed SQL script: %#v", s.steps)
		}
	})
	return Store{DB: db}
}

func invitationDeleteQuery(query string, id int64, data ...driver.Value) step {
	s := step{kind: "query", query: query, args: []any{id}}
	if len(data) != 0 {
		s.data = [][]driver.Value{data}
	}
	return s
}

func invitationDeleteRow(id int64, locked bool, kind string, target, sender int64, email string, recipient driver.Value) step {
	query := invitationWriteColumns
	if locked {
		query += ` FOR UPDATE`
	}
	return invitationDeleteQuery(query, id, id, kind, target, email, sender, "pending", int64(1), nil, recipient)
}

const (
	bulkDeleteActorSQL  = `SELECT email, role FROM users WHERE id = ?`
	bulkDeleteParentSQL = `SELECT uid FROM connections WHERE id = ? FOR UPDATE`
	bulkDeleteCamSQL    = `SELECT r.connection_id FROM cams AS c JOIN connection_resources AS r ON r.id = c.connection_resource_id
		WHERE c.id = ? AND r.resource_type = 'camera'`
	bulkDeleteSwitchSQL = `SELECT connection_id FROM switches WHERE id = ? AND added_by = 'auto'`
	bulkDeleteSQL       = `DELETE FROM invitations WHERE id = ?`
)

func TestInvitationBulkDeleteLockOrderAndRollback(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	ids := []int64{9, 6, 8, 6, 3}
	conn := func(locked bool) step {
		return invitationDeleteRow(9, locked, "connections", 10, 4, "other@example.test", nil)
	}
	cam := func(locked bool) step {
		return invitationDeleteRow(8, locked, "cams", 25, 4, "old@example.test", int64(7))
	}
	switches := func(id int64, locked bool) step {
		return invitationDeleteRow(id, locked, "switches", 32, 7, "guest@example.test", nil)
	}
	for _, tc := range []struct {
		name       string
		deleteErr  error
		finish     string
		currentUID int64
		wantErr    error
	}{
		{"ordered locks and deduplicated deletes", nil, "commit", 7, nil},
		{"changed owner is hidden before any delete", nil, "rollback", 4, ErrInvitationWriteNotFound},
		{"failed delete rolls back earlier writes", errors.New("write failed"), "rollback", 7, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := []step{
				{kind: "begin"},
				conn(false),
				invitationDeleteQuery(bulkDeleteActorSQL, 7, "new@example.test", "user"),
				invitationDeleteQuery(`SELECT uid FROM connections WHERE id = ?`, 10, int64(7)),
				switches(6, false), cam(false), switches(3, false),
				invitationDeleteQuery(bulkDeleteSwitchSQL, 32, int64(20)),
				invitationDeleteQuery(bulkDeleteCamSQL, 25, int64(10)),
				invitationDeleteQuery(bulkDeleteParentSQL, 10, tc.currentUID),
				invitationDeleteQuery(bulkDeleteParentSQL, 20, int64(7)),
				invitationDeleteQuery(`SELECT owner FROM cams WHERE id = ? FOR UPDATE`, 25, int64(7)),
				invitationDeleteQuery(bulkDeleteCamSQL, 25, int64(10)),
				invitationDeleteQuery(`SELECT owner FROM switches WHERE id = ? FOR UPDATE`, 32, int64(7)),
				invitationDeleteQuery(bulkDeleteSwitchSQL, 32, int64(20)),
				invitationDeleteQuery(bulkDeleteActorSQL+` LOCK IN SHARE MODE`, 7, "new@example.test", "user"),
				switches(3, true), switches(6, true), cam(true), conn(true),
			}
			if tc.wantErr == nil {
				steps = append(steps,
					step{kind: "exec", query: bulkDeleteSQL, args: []any{int64(3)}, affected: 1},
					step{kind: "exec", query: bulkDeleteSQL, args: []any{int64(6)}, affected: 1, err: tc.deleteErr})
				if tc.deleteErr == nil {
					steps = append(steps,
						step{kind: "exec", query: bulkDeleteSQL, args: []any{int64(8)}, affected: 1},
						step{kind: "exec", query: bulkDeleteSQL, args: []any{int64(9)}, affected: 1})
				}
			}
			steps = append(steps, step{kind: tc.finish})
			s := testInvitationDeleteStore(t, steps...)
			wantErr := tc.wantErr
			if tc.deleteErr != nil {
				wantErr = tc.deleteErr
			}
			if err := s.DeleteInvitations(context.Background(), p, ids); !errors.Is(err, wantErr) || !slices.Equal(ids, []int64{9, 6, 8, 6, 3}) {
				t.Fatalf("delete got %v, want %v; ids=%v", err, wantErr, ids)
			}
		})
	}
}

func TestInvitationBulkDeleteMovedBindingRetriesFromDiscovery(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	var steps []step
	for _, parent := range []int64{20, 10} {
		steps = append(steps, step{kind: "begin"},
			invitationDeleteRow(5, false, "cams", 9, 7, "guest@example.test", nil),
			invitationDeleteQuery(bulkDeleteActorSQL, 7, "sender@example.test", "user"),
			invitationDeleteQuery(bulkDeleteCamSQL, 9, parent),
			invitationDeleteQuery(bulkDeleteParentSQL, parent, int64(7)),
			invitationDeleteQuery(`SELECT owner FROM cams WHERE id = ? FOR UPDATE`, 9, int64(7)),
			invitationDeleteQuery(bulkDeleteCamSQL, 9, int64(10)))
		if parent == 20 {
			steps = append(steps, step{kind: "rollback"})
		}
	}
	steps = append(steps,
		invitationDeleteQuery(bulkDeleteActorSQL+` LOCK IN SHARE MODE`, 7, "sender@example.test", "user"),
		invitationDeleteRow(5, true, "cams", 9, 7, "guest@example.test", nil),
		step{kind: "exec", query: bulkDeleteSQL, args: []any{int64(5)}, affected: 1},
		step{kind: "commit"})
	s := testInvitationDeleteStore(t, steps...)
	if err := s.DeleteInvitations(context.Background(), p, []int64{5}); err != nil {
		t.Fatal(err)
	}
}

func TestInvitationBulkDeleteHidesDifferentUnicodeRecipient(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	s := testInvitationDeleteStore(t,
		step{kind: "begin"},
		invitationDeleteRow(5, false, "cams", 9, 4, "İ@example.test", nil),
		invitationDeleteQuery(bulkDeleteActorSQL, 7, "i@example.test", "user"),
		step{kind: "rollback"})
	if err := s.DeleteInvitations(context.Background(), p, []int64{5}); !errors.Is(err, ErrInvitationWriteNotFound) {
		t.Fatalf("wanted opaque not found, got %v", err)
	}
}
