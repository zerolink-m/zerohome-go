package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strconv"
	"testing"
)

func connectionDeleteLocks(p Principal, id int64, credentials bool) []step {
	visible, args := connectionVisibility(p)
	locks := []step{
		{kind: "query", query: `SELECT c.uid, c.enabled FROM connections AS c WHERE ` + visible + ` AND c.id = ? FOR UPDATE`, args: append(args, id), data: [][]driver.Value{{int64(7), int64(0)}}},
		{kind: "query", query: `SELECT 1 FROM connection_resources WHERE connection_id = ? LIMIT 1 FOR UPDATE`, args: []any{id}},
		{kind: "query", query: `SELECT 1 FROM switches WHERE connection_id = ? LIMIT 1 FOR UPDATE`, args: []any{id}},
		{kind: "query", query: `SELECT 1 FROM invitations WHERE device_type = 'connections' AND device_id = ? LIMIT 1 FOR UPDATE`, args: []any{id}},
		{kind: "query", query: `SELECT 1 FROM user_tile_layout WHERE tile_key = ? LIMIT 1 FOR UPDATE`, args: []any{"connection:" + strconv.FormatInt(id, 10)}},
		{kind: "query", query: `SELECT 1 FROM favorites WHERE device_type = 'connections' AND device_id = ? LIMIT 1 FOR UPDATE`, args: []any{id}},
		{kind: "query", query: `SELECT 1 FROM notification_jobs WHERE device_type = 'connections' AND device_id = ? LIMIT 1 FOR UPDATE`, args: []any{id}},
		{kind: "query", query: `SELECT 1 FROM connection_credentials WHERE connection_id = ? FOR UPDATE`, args: []any{id}},
	}
	if credentials {
		locks[len(locks)-1].data = [][]driver.Value{{int64(1)}}
	}
	return locks
}

func connectionDeleteWrites(id, credentials int64) []step {
	return []step{
		{kind: "exec", query: `DELETE FROM connection_credentials WHERE connection_id = ?`, args: []any{id}, affected: credentials},
		{kind: "exec", query: `DELETE FROM connections WHERE id = ? AND uid = ? AND enabled = 0`, args: []any{id, int64(7)}, affected: 1},
	}
}

func TestDeleteConnectionScope(t *testing.T) {
	owner := Principal{UserID: 7, Role: "user"}
	admin := Principal{UserID: 8, Role: "admin"}
	guest := Principal{UserID: 8, Role: "user"}
	for _, tc := range []struct {
		name string
		p    Principal
		want error
	}{
		{"owner", owner, nil}, {"admin", admin, nil}, {"guest", guest, ErrConnectionNotManageable},
		{"hidden", guest, ErrConnectionNotFound}, {"enabled", admin, ErrConnectionDeleteLocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			locks := connectionDeleteLocks(tc.p, 4, true)
			steps := []step{{kind: "begin"}}
			if tc.want == nil {
				steps = append(steps, locks...)
				steps = append(steps, connectionDeleteWrites(4, 1)...)
				steps = append(steps, step{kind: "commit"})
			} else {
				locks[0].data[0][1] = int64(1)
				if tc.want == ErrConnectionNotFound {
					locks[0].data = nil
				}
				steps = append(steps, locks[0], step{kind: "rollback"})
			}
			if err := testStore(t, steps...).DeleteConnection(context.Background(), tc.p, 4); err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	for i, name := range []string{"resources including cameras", "switches", "invitations", "layout", "favorites", "jobs"} {
		t.Run(name, func(t *testing.T) {
			locks := connectionDeleteLocks(owner, 4, true)[:i+2]
			locks[i+1].data = [][]driver.Value{{int64(1)}}
			steps := append([]step{{kind: "begin"}}, locks...)
			s := testStore(t, append(steps, step{kind: "rollback"})...)
			if err := s.DeleteConnection(context.Background(), owner, 4); err != ErrConnectionDeleteLocked {
				t.Fatal(err)
			}
		})
	}
}

func TestDeleteConnectionsPreflight(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	for _, partial := range []bool{false, true} {
		steps := append([]step{{kind: "begin"}}, connectionDeleteLocks(p, 4, true)...)
		blocked := connectionDeleteLocks(p, 5, false)[0]
		blocked.data[0][1] = int64(1)
		steps = append(steps, blocked)
		if partial {
			steps = append(steps, connectionDeleteLocks(p, 6, false)...)
			steps = append(steps, connectionDeleteWrites(4, 1)...)
			steps = append(steps, connectionDeleteWrites(6, 0)...)
			steps = append(steps, step{kind: "commit"})
		} else {
			steps = append(steps, step{kind: "rollback"})
		}
		got, err := testStore(t, steps...).DeleteConnections(context.Background(), p, []int64{4, 5, 6}, partial)
		if partial {
			if err != nil || !slices.Equal(got, []error{nil, ErrConnectionDeleteLocked, nil}) {
				t.Fatalf("partial: %v %v", got, err)
			}
		} else if err != ErrConnectionDeleteLocked || got != nil {
			t.Fatalf("atomic: %v %v", got, err)
		}
	}
	s := testStore(t, step{kind: "begin"}, step{kind: "rollback"})
	got, err := s.DeleteConnections(context.Background(), p, []int64{0, 1 << 32}, true)
	if err != nil || !slices.Equal(got, []error{ErrConnectionNotFound, ErrConnectionNotFound}) {
		t.Fatalf("all failed: %v %v", got, err)
	}
}

func TestDeleteConnectionsRollback(t *testing.T) {
	p := Principal{UserID: 7, Role: "user"}
	for _, failure := range []string{"dependency lock", "credential lock", "credential delete", "credential count", "parent delete", "parent count", "commit"} {
		t.Run(failure, func(t *testing.T) {
			steps := append([]step{{kind: "begin"}}, connectionDeleteLocks(p, 4, true)...)
			steps = append(steps, connectionDeleteLocks(p, 5, true)...)
			switch failure {
			case "dependency lock":
				steps = steps[:len(steps)-1]
			case "credential lock":
			default:
				steps = append(steps, connectionDeleteWrites(4, 1)...)
				steps = append(steps, connectionDeleteWrites(5, 1)...)
				switch failure {
				case "credential delete", "credential count":
					steps = steps[:len(steps)-1]
				case "commit":
					steps = append(steps, step{kind: "commit"})
				}
			}
			if failure == "credential count" || failure == "parent count" {
				steps[len(steps)-1].affected = 0
			} else {
				steps[len(steps)-1].err = errors.New("synthetic failure")
			}
			if failure != "commit" {
				steps = append(steps, step{kind: "rollback"})
			}
			got, err := testStore(t, steps...).DeleteConnections(context.Background(), p, []int64{4, 5}, true)
			if err == nil || got != nil {
				t.Fatalf("returned success: %v %v", got, err)
			}
		})
	}
}
