package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestPatchCameraTransaction(t *testing.T) {
	owner := Principal{UserID: 7, Role: "user"}
	admin := Principal{UserID: 8, Role: "admin"}
	id := int64(11)
	now := time.Unix(200, 0)
	name := "renamed"
	allOff := CameraPatch{Name: &name, Disable: true, DisableNotification: true, DisableRecording: true, DisableONVIF: true, DisableONVIFSnapshot: true, DisableONVIFPTZ: true}
	lock := func(p Principal, resource any, current string, off bool) step {
		q := `SELECT cam.owner, cam.connection_resource_id, cam.name, cam.enabled, cam.notify, cam.record,
 cam.onvif_enabled, cam.onvif_snapshot_enabled, cam.onvif_ptz_enabled, cam.updated_at` + cameraAvailable
		args := []any{}
		if p.Role != "admin" {
			q += cameraPatchGrant
			args = append(args, p.UserID, p.UserID)
		}
		flag := int64(1)
		if off {
			flag = 0
		}
		return step{kind: "query", query: q + ` AND cam.id = ? FOR UPDATE`, args: append(args, id),
			data: [][]driver.Value{{owner.UserID, resource, current, flag, flag, flag, flag, flag, flag, int64(100)}}}
	}
	read := func(p Principal, current string, ts int64) step {
		cols, args := cameraProjection(p)
		return step{kind: "query", query: `SELECT ` + cols + ` FROM cams AS cam WHERE id = ? AND owner = ? AND connection_resource_id IS NULL`,
			args: append(args, id, owner.UserID), data: [][]driver.Value{{
				id, owner.UserID, current, int64(0), "rtsp", int64(554), nil, int64(0), int64(0), int64(0), int64(0), "local",
				nil, nil, nil, nil, ts, int64(10), "192.0.2.1", "/live", int64(0), "user", "fixture-pass", nil, nil, nil, nil, []byte(`{"local":{"path":"/fixture"}}`),
			}}}
	}
	recording := func(p Principal, allow any) step {
		return step{kind: "query", query: `SELECT allowrecord FROM users WHERE id = ? FOR UPDATE`, args: []any{p.UserID}, data: [][]driver.Value{{allow}}}
	}
	update := step{kind: "exec", query: `UPDATE cams SET name = ?, enabled = 0, notify = 0, record = 0, onvif_enabled = 0, onvif_snapshot_enabled = 0, onvif_ptz_enabled = 0, updated_at = ? WHERE id = ? AND owner = ? AND connection_resource_id IS NULL`,
		args: []any{name, now.Unix(), id, owner.UserID}, affected: 1}
	touch := step{kind: "exec", query: `UPDATE cams SET updated_at = ? WHERE id = ? AND owner = ? AND connection_resource_id IS NULL`, args: []any{now.Unix(), id, owner.UserID}, affected: 1}
	missing := lock(owner, nil, "", false)
	missing.data = nil
	zeroRows, failedUpdate := update, update
	zeroRows.affected = 0
	failure := errors.New("synthetic DB failure")
	failedUpdate.err = failure
	failedRead := read(owner, name, now.Unix())
	failedRead.err = failure
	begin, commit, rollback := step{kind: "begin"}, step{kind: "commit"}, step{kind: "rollback"}
	t.Run("source", func(t *testing.T) {
		owner, admin := owner, admin
		owner.SessionID = 9
		admin.SessionID = 10
		address, port, path, user, pass := "192.0.2.1", int64(554), "/live", "user", "fixture-pass"
		edit := CameraPatch{Address: &address, Port: &port, Path: &path, Username: &user, Password: &pass}
		source := func(addr string) step {
			return step{kind: "query", query: lockPatchSource, args: []any{id, owner.UserID}, data: [][]driver.Value{{addr, int64(8554), "/old", "previous", "old-pass"}}}
		}
		free := step{kind: "query", query: lockPatchAssignment, args: []any{id}}
		assigned := free
		assigned.data = [][]driver.Value{{int64(1)}}
		session := func(p Principal) step {
			return step{kind: "query", query: lockPatchSession, args: []any{p.SessionID, p.UserID}, data: [][]driver.Value{{p.Role, int64(199)}}}
		}
		clock := step{kind: "query", query: `SELECT UNIX_TIMESTAMP()`, data: [][]driver.Value{{int64(200)}}}
		write := step{kind: "exec", query: `UPDATE cams SET address = ?, port = ?, path = ?, username = ?, password = ?, updated_at = ? WHERE id = ? AND owner = ? AND connection_resource_id IS NULL` + disabledRTSP, args: []any{address, port, path, user, pass, now.Unix(), id, owner.UserID}, affected: 1}
		for _, p := range []Principal{owner, admin} {
			projection := read(p, name, now.Unix())
			projection.query += disabledRTSP
			row, changed, err := testStore(t, begin, lock(p, nil, name, true), source("192.0.2.2"), free, session(p), clock, write, projection, commit).PatchCamera(context.Background(), p, id, edit, now)
			if err != nil || !changed || row.Password != pass {
				t.Fatal("source edit failed", err)
			}
		}
		same := source(address)
		same.data[0] = []driver.Value{address, port, path, user, pass}
		projection := read(owner, name, now.Unix())
		projection.query += disabledRTSP
		stamp := touch
		stamp.query += disabledRTSP
		_, changed, err := testStore(t, begin, lock(owner, nil, name, true), same, free, session(owner), clock, stamp, projection, commit).PatchCamera(context.Background(), owner, id, CameraPatch{Password: &pass}, now)
		if err != nil || changed {
			t.Fatal("source no-op failed", err)
		}
		inactive := lock(owner, nil, name, true)
		nonRTSP := source(address)
		nonRTSP.data = nil
		stale := session(admin)
		stale.data[0][0] = "user"
		for _, tc := range []struct {
			p     Principal
			steps []step
			want  error
		}{
			{owner, []step{inactive, same, assigned}, ErrInvalidCameraPatch},
			{owner, []step{inactive, nonRTSP}, ErrInvalidCameraPatch},
			{owner, []step{inactive, source("127.0.0.1")}, ErrInvalidCameraPatch},
			{admin, []step{lock(admin, nil, name, true), same, free, stale}, ErrTokenInvalid},
			{admin, []step{lock(admin, int64(5), name, true)}, ErrImportedCameraReadOnly},
		} {
			steps := append([]step{begin}, tc.steps...)
			row, _, err := testStore(t, append(steps, rollback)...).PatchCamera(context.Background(), tc.p, id, CameraPatch{Password: &pass}, now)
			if !errors.Is(err, tc.want) || row.ID != 0 {
				t.Fatal("unsafe source patch", err)
			}
		}
		for _, idx := range []int{3, 5, 6, 7, 8} {
			active := lock(owner, nil, name, true)
			active.data[0][idx] = int64(1)
			rows, err := testStore(t, begin, active, commit).PatchCameras(context.Background(), owner, []CameraPatchItem{{id, CameraPatch{Disable: true, Password: &pass}}}, true, now)
			if err != nil || len(rows) != 1 || rows[0].Err != ErrInvalidCameraPatch {
				t.Fatal("active source accepted")
			}
		}
	})
	t.Run("bulk", func(t *testing.T) {
		second := int64(12)
		lockSecond := func(resource any) step {
			q := lock(owner, resource, "old", false)
			q.args[len(q.args)-1] = second
			return q
		}
		invisible := lockSecond(nil)
		invisible.data = nil
		invited := lockSecond(nil)
		invited.data[0][0] = int64(9)
		badRead := read(owner, name, now.Unix())
		badRead.args[len(badRead.args)-2] = second // returns the first ID instead
		first := []step{begin, lock(owner, nil, "old", false), recording(owner, int64(1)), update, read(owner, name, now.Unix())}
		for _, tc := range []struct {
			name             string
			partial          bool
			rest             []step
			wantErr, itemErr error
		}{
			{"atomic missing", false, []step{invisible, rollback}, ErrCameraNotFound, nil},
			{"atomic invitee", false, []step{invited, rollback}, ErrCameraNotManageable, nil},
			{"atomic imported", false, []step{lockSecond(int64(3)), rollback}, ErrImportedCameraReadOnly, nil},
			{"atomic recording", false, []step{lockSecond(nil), recording(owner, nil), rollback}, ErrCameraRecordingNotAllowed, nil},
			{"partial missing", true, []step{invisible, commit}, nil, ErrCameraNotFound},
			{"partial invitee", true, []step{invited, commit}, nil, ErrCameraNotManageable},
			{"partial imported", true, []step{lockSecond(int64(3)), commit}, nil, ErrImportedCameraReadOnly},
			{"partial recording", true, []step{lockSecond(nil), recording(owner, nil), commit}, nil, ErrCameraRecordingNotAllowed},
			{"partial commit fails", true, []step{invisible, {kind: "commit", err: failure}}, failure, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				items := []CameraPatchItem{{id, allOff}, {second, CameraPatch{DisableRecording: true}}}
				rows, err := testStore(t, append(first, tc.rest...)...).PatchCameras(context.Background(), owner, items, tc.partial, now)
				if !errors.Is(err, tc.wantErr) || err != nil && rows != nil {
					t.Fatalf("unexpected batch result: %v, %d rows", err, len(rows))
				}
				if err == nil && (len(rows) != 2 || rows[0].ID != id || rows[0].Camera.ID != id || !rows[0].Changed || rows[0].Err != nil || rows[1].ID != second || rows[1].Camera.CameraOwnerMetadata != nil || !errors.Is(rows[1].Err, tc.itemErr)) {
					t.Fatal("wrong partial results")
				}
			})
		}
		items := []CameraPatchItem{{id, allOff}, {second, CameraPatch{}}}
		for _, fail := range []bool{false, true} {
			projection := read(owner, "old", 100)
			projection.args[len(projection.args)-2] = second
			projection.data[0][0] = second
			end := commit
			if fail {
				projection, end = badRead, rollback
			}
			rows, err := testStore(t, append(first, lockSecond(nil), projection, end)...).PatchCameras(context.Background(), owner, items, fail, now)
			if fail && (err == nil || rows != nil) || !fail && (err != nil || len(rows) != 2 || rows[1].Camera.ID != second || rows[1].Changed) {
				t.Fatalf("unexpected projection outcome: %v", err)
			}
		}
	})
	for _, tc := range []struct {
		label   string
		p       Principal
		patch   CameraPatch
		steps   []step
		changed bool
		wantErr error
	}{
		{"owner edits only allowed columns", owner, allOff, []step{begin, lock(owner, nil, "old", false), recording(owner, int64(1)), update, read(owner, name, now.Unix()), commit}, true, nil},
		{"admin can edit foreign local camera", admin, allOff, []step{begin, lock(admin, nil, "old", false), recording(admin, int64(1)), update, read(admin, name, now.Unix()), commit}, true, nil},
		{"explicit unchanged name still touches timestamp", owner, CameraPatch{Name: &name}, []step{begin, lock(owner, nil, name, true), touch, read(owner, name, now.Unix()), commit}, false, nil},
		{"empty patch does not touch timestamp", owner, CameraPatch{}, []step{begin, lock(owner, nil, name, true), read(owner, name, 100), commit}, false, nil},
		{"guest cannot write", Principal{UserID: 8, Role: "user"}, allOff, []step{begin, lock(Principal{UserID: 8, Role: "user"}, nil, "old", false), rollback}, false, ErrCameraNotManageable},
		{"admin cannot patch imported", admin, allOff, []step{begin, lock(admin, int64(33), "old", false), rollback}, false, ErrImportedCameraReadOnly},
		{"owner cannot patch imported", owner, allOff, []step{begin, lock(owner, int64(33), "old", false), rollback}, false, ErrImportedCameraReadOnly},
		{"missing or invisible", owner, allOff, []step{begin, missing, rollback}, false, ErrCameraNotFound},
		{"record permission denied", owner, allOff, []step{begin, lock(owner, nil, "old", false), recording(owner, nil), rollback}, false, ErrCameraRecordingNotAllowed},
		{"update affects no rows", owner, allOff, []step{begin, lock(owner, nil, "old", false), recording(owner, int64(1)), zeroRows, rollback}, false, errors.New("camera patch did not affect exactly one row")},
		{"update fails", owner, allOff, []step{begin, lock(owner, nil, "old", false), recording(owner, int64(1)), failedUpdate, rollback}, false, failure},
		{"projection fails", owner, allOff, []step{begin, lock(owner, nil, "old", false), recording(owner, int64(1)), update, failedRead, rollback}, false, failure},
		{"commit fails", owner, allOff, []step{begin, lock(owner, nil, "old", false), recording(owner, int64(1)), update, read(owner, name, now.Unix()), {kind: "commit", err: failure}}, false, failure},
	} {
		t.Run(tc.label, func(t *testing.T) {
			row, changed, err := testStore(t, tc.steps...).PatchCamera(context.Background(), tc.p, id, tc.patch, now)
			if changed != tc.changed || !errors.Is(err, tc.wantErr) && (err == nil || tc.wantErr == nil || err.Error() != tc.wantErr.Error()) {
				t.Fatalf("changed=%v, error=%v; want %v, %v", changed, err, tc.changed, tc.wantErr)
			}
			if err != nil {
				if row.ID != 0 || row.CameraOwnerMetadata != nil {
					t.Fatal("returned uncommitted or unauthorized metadata")
				}
			} else if row.ID != id || row.Owner != owner.UserID || row.Name != name || row.Record != 0 || row.Enabled != 0 || row.ONVIFEnabled != 0 || row.CameraOwnerMetadata == nil || row.Notify != 0 || row.Password != "fixture-pass" || row.Path != "/live" {
				t.Fatal("unexpected camera or unintended change to stored source fields")
			}
		})
	}
}

func TestPatchCameraRejectsInvalidInputBeforeSQL(t *testing.T) {
	s := testStore(t)
	p := Principal{UserID: 7, Role: "user"}
	now := time.Unix(200, 0)
	for _, batch := range [][]CameraPatchItem{nil, {{ID: 1}, {ID: 1}}, make([]CameraPatchItem, MaxCameraCreateBulk+1)} {
		if rows, err := s.PatchCameras(context.Background(), p, batch, true, now); rows != nil || !errors.Is(err, ErrInvalidCameraPatch) {
			t.Fatalf("invalid batch: %v", err)
		}
	}
	for _, name := range []string{strings.Repeat("é", 256), "\xff"} {
		if _, _, err := s.PatchCamera(context.Background(), p, 11, CameraPatch{Name: &name}, now); !errors.Is(err, ErrInvalidCameraPatch) {
			t.Fatalf("invalid name: %v", err)
		}
	}
	if _, _, err := s.PatchCamera(context.Background(), Principal{UserID: 7, Role: "guest"}, 11, CameraPatch{}, now); !errors.Is(err, ErrForbidden) {
		t.Fatalf("invalid principal: %v", err)
	}
	if _, _, err := s.PatchCamera(context.Background(), p, 0, CameraPatch{}, now); !errors.Is(err, ErrCameraNotFound) {
		t.Fatalf("invalid ID: %v", err)
	}
}

func TestPatchCameraUnsafeSource(t *testing.T) {
	s := testStore(t)
	check := func(p CameraPatch) {
		t.Helper()
		_, _, err := s.PatchCamera(context.Background(), Principal{UserID: 1, Role: "user", SessionID: 1}, 1, p, time.Now())
		if err != ErrInvalidCameraPatch {
			t.Fatal("invalid source reached DB")
		}
	}
	for _, a := range []string{"localhost", "127.0.0.1", "::1", "::ffff:127.0.0.1", "169.254.169.254", "0.0.0.0", "224.0.0.1", "fe80::1%eth0", "192.0.2.1:554", "192.0.2.1@host"} {
		check(CameraPatch{Address: &a})
	}
	for _, v := range []string{"//host", "/rtsp://host", "/%2fhost", "/%00", "/a#b", "/bad%", "/a b", "/a\\b"} {
		check(CameraPatch{Path: &v})
	}
	for _, v := range []string{"", "a\x00", "a\r\n", "\xff", strings.Repeat("a", 256)} {
		check(CameraPatch{Username: &v})
		check(CameraPatch{Password: &v})
	}
	for _, n := range []int64{0, -1, 65536} {
		check(CameraPatch{Port: &n})
	}
}
