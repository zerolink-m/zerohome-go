package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestShareStoreVisibilityAndAtomicRevoke(t *testing.T) {
	ctx := context.Background()
	owner := Principal{UserID: 7, Role: "user"}
	admin := Principal{UserID: 9, Role: "admin"}
	row := func(id, uid int64) []driver.Value {
		return []driver.Value{id, uid, "stream", "cams", int64(4), nil, int64(10), int64(11)}
	}
	sc := &script{t: t, steps: []step{
		{kind: "begin"},
		{kind: "query", query: "SELECT COUNT(*) FROM sharings WHERE uid = ? AND `type` = ? AND device_id = ?", args: []any{int64(7), "stream", int64(4)}, data: [][]driver.Value{{int64(1)}}},
		{kind: "query", query: "SELECT " + shareColumns + " FROM sharings WHERE uid = ? AND `type` = ? AND device_id = ? ORDER BY updated_at DESC, id ASC LIMIT ? OFFSET ?", args: []any{int64(7), "stream", int64(4), int64(25), int64(0)}, data: [][]driver.Value{row(2, 7)}},
		{kind: "commit"},
		{kind: "query", query: "SELECT " + shareColumns + " FROM sharings WHERE uid = ? AND id IN (?, ?)", args: []any{int64(7), int64(2), int64(1)}, data: [][]driver.Value{row(2, 7)}},
		{kind: "query", query: "SELECT " + shareColumns + " FROM sharings WHERE 1 = 1 AND id IN (?, ?)", args: []any{int64(2), int64(1)}, data: [][]driver.Value{row(1, 8), row(2, 7)}},
		{kind: "begin"},
		{kind: "exec", query: "DELETE FROM sharings WHERE uid = ? AND id IN (?, ?)", args: []any{int64(7), int64(1), int64(2)}, affected: 1},
		{kind: "rollback"},
		{kind: "begin"},
		{kind: "exec", query: "DELETE FROM sharings WHERE 1 = 1 AND id IN (?, ?)", args: []any{int64(1), int64(2)}, affected: 2},
		{kind: "commit"},
	}}
	db := sql.OpenDB(sc)
	defer db.Close()
	s := Store{DB: db}
	q := RuntimeQuery{Limit: 25, Sort: []filtering.SortTerm{{Field: "updated_at", Desc: true}}, Search: []listquery.SearchTerm{
		{Field: "type", Method: "equals", Value: "stream"}, {Field: "device_id", Method: "exactly", Value: "4"},
	}}
	listed, total, err := s.ListShares(ctx, owner, q)
	if err != nil || len(listed) != 1 || total != 1 || listed[0].UID != owner.UserID {
		t.Fatalf("list: %#v %d %v", listed, total, err)
	}
	ids := []int64{2, 1}
	if rows, err := s.GetShares(ctx, owner, ids); !errors.Is(err, ErrShareNotFound) || rows != nil {
		t.Fatalf("bulk get mixed ownership: %#v %v", rows, err)
	}
	if rows, err := s.GetShares(ctx, admin, ids); err != nil || len(rows) != 2 || rows[0].ID != 2 || rows[1].ID != 1 {
		t.Fatalf("admin bulk get order: %#v %v", rows, err)
	}
	if err := s.RevokeShares(ctx, owner, ids); !errors.Is(err, ErrShareNotFound) {
		t.Fatalf("atomic revoke: %v", err)
	}
	if err := s.RevokeShares(ctx, admin, ids); err != nil || !reflect.DeepEqual(ids, []int64{2, 1}) || len(sc.steps) != 0 {
		t.Fatalf("admin revoke: %v, IDs %v, remaining steps %v", err, ids, sc.steps)
	}
}

func TestShareStoreCreation(t *testing.T) {
	const camSQL = "SELECT owner FROM cams WHERE id = ? FOR UPDATE"
	const switchSQL = "SELECT owner FROM switches WHERE id = ? FOR UPDATE"
	const recordSQL = "SELECT owner, connection_resource_id, record, record_type, record_metadata FROM cams WHERE id = ? FOR UPDATE"
	const insertSQL = "INSERT INTO sharings (uid, `type`, device_type, device_id, filename, added_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
	ctx := context.Background()
	root := t.TempDir()
	dir := filepath.Join(root, "4")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	name := "video.mp4"
	if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(map[string]any{"local": map[string]any{"path": dir}})
	if err != nil {
		t.Fatal(err)
	}
	owner := Principal{UserID: 7, Role: "user"}
	admin := Principal{UserID: 9, Role: "admin"}
	cam := NewShare{Type: "stream", DeviceType: "cams", DeviceID: 4, TTL: 60}
	switchUse := NewShare{Type: "device_use", DeviceType: "switches", DeviceID: 5, TTL: 3600}
	record := NewShare{Type: "record", DeviceType: "cams", DeviceID: 4, TTL: 60, Filename: &name}
	for _, tc := range []struct {
		name    string
		actor   Principal
		inputs  []NewShare
		steps   []step
		wantErr error
	}{
		{"mixed ownership rolls back prior insert", owner, []NewShare{cam, switchUse}, []step{
			{kind: "query", query: camSQL, args: []any{int64(4)}, data: [][]driver.Value{{int64(7)}}},
			{kind: "exec", query: insertSQL, args: []any{int64(7), "stream", "cams", int64(4), nil, int64(123), int64(123)}, affected: 12},
			{kind: "query", query: switchSQL, args: []any{int64(5)}, data: [][]driver.Value{{int64(8)}}},
		}, ErrShareDeviceForbidden},
		{"admin can create switch share with self as issuer", admin, []NewShare{switchUse}, []step{
			{kind: "query", query: switchSQL, args: []any{int64(5)}, data: [][]driver.Value{{int64(8)}}},
			{kind: "exec", query: insertSQL, args: []any{int64(9), "device_use", "switches", int64(5), nil, int64(123), int64(123)}, affected: 12},
		}, nil},
		{"local record", owner, []NewShare{record}, []step{
			{kind: "query", query: recordSQL, args: []any{int64(4)}, data: [][]driver.Value{{int64(7), nil, int64(1), "local", meta}}},
			{kind: "exec", query: insertSQL, args: []any{int64(7), "record", "cams", int64(4), name, int64(123), int64(123)}, affected: 12},
		}, nil},
		{"cloud record rejected", owner, []NewShare{record}, []step{
			{kind: "query", query: recordSQL, args: []any{int64(4)}, data: [][]driver.Value{{int64(7), int64(9), int64(1), "local", meta}}},
		}, ErrShareCloudRecording},
		{"wrong scope", owner, []NewShare{{Type: "stream", DeviceType: "switches", DeviceID: 5, TTL: 60}}, nil, ErrShareInvalidScope},
	} {
		t.Run(tc.name, func(t *testing.T) {
			finish := "commit"
			if tc.wantErr != nil {
				finish = "rollback"
			}
			steps := append([]step{{kind: "begin"}}, tc.steps...)
			steps = append(steps, step{kind: finish})
			sc := &shareCreateScript{script: &script{t: t, steps: steps}}
			db := sql.OpenDB(sc)
			defer db.Close()
			rows, err := (Store{DB: db, RecordingRoot: root}).CreateShares(ctx, tc.actor, tc.inputs, 123)
			if !errors.Is(err, tc.wantErr) || len(sc.steps) != 0 {
				t.Fatalf("create: %#v %v, remaining steps %v", rows, err, sc.steps)
			}
			if tc.wantErr != nil && rows != nil || tc.wantErr == nil && (len(rows) != 1 || rows[0].ID != 12 || rows[0].UID != tc.actor.UserID || rows[0].Filename != tc.inputs[0].Filename) {
				t.Fatalf("unexpected result: %#v", rows)
			}
		})
	}
}

type shareCreateScript struct{ *script }

func (s *shareCreateScript) Connect(context.Context) (driver.Conn, error) { return s, nil }

func (s *shareCreateScript) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	step := s.next("exec", query, args)
	return createdUserID(step.affected), step.err
}

func TestShareRecordingScope(t *testing.T) {
	root := t.TempDir()
	dir, outside := filepath.Join(root, "4"), filepath.Join(root, "5")
	for _, path := range []string{dir, outside} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{filepath.Join(dir, "local.MP4"), filepath.Join(outside, "outside.mp4"), filepath.Join(dir, "clip.txt")} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "directory.mp4"), 0700); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{"escape.mp4": filepath.Join(outside, "outside.mp4"), "alias.mp4": "local.MP4"} {
		if err := os.Symlink(path, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := json.Marshal(map[string]any{"local": map[string]any{"path": dir}})
	if err != nil {
		t.Fatal(err)
	}
	if err := checkShareRecording(context.Background(), root, 4, "local.MP4", 1, "local", meta); err != nil {
		t.Fatal(err)
	}
	if err := checkShareRecording(context.Background(), "", 4, "local.MP4", 1, "local", meta); !errors.Is(err, ErrShareRecordingNotConfigured) {
		t.Fatalf("recording root is not configured: %v", err)
	}
	if err := checkShareRecording(context.Background(), root, 5, "local.MP4", 1, "local", meta); !errors.Is(err, ErrShareRecordingNotFound) {
		t.Fatalf("file outside configured root: %v", err)
	}
	if err := checkShareRecording(context.Background(), root, 4, "local.MP4", 0, "local", meta); !errors.Is(err, ErrShareRecordingNotConfigured) {
		t.Fatalf("disabled recording: %v", err)
	}
	for _, name := range []string{"", ".", "..", "../outside.mp4", "sub/local.MP4", `sub\local.MP4`, "escape.mp4", "alias.mp4", "clip.txt", "directory.mp4", "missing.mp4", "x\x00.mp4"} {
		if err := checkShareRecording(context.Background(), root, 4, name, 1, "local", meta); !errors.Is(err, ErrShareRecordingNotFound) {
			t.Errorf("recording %q: %v", name, err)
		}
	}
}
