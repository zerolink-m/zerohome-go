package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestPatchGlobalSettingTransaction(t *testing.T) {
	const key = "MOTION_DETECTION_ENABLED"
	ctx, now := context.Background(), time.Unix(1_700_000_000, 0)
	admin := Principal{UserID: 1, Role: "admin"}
	for _, tc := range []struct {
		name     string
		steps    []step
		revision int64
		wantErr  error
	}{
		{"existing (including no-op)", []step{
			{kind: "query", query: lockGlobalRevisionSQL, data: [][]driver.Value{{int64(10)}}},
			{kind: "query", query: lockGlobalKeysSQL, data: [][]driver.Value{{key}, {"JWT_SECRET_SHARE"}}},
			{kind: "query", query: lockNodeKeysSQL, data: [][]driver.Value{{"node-1", "CLUSTER_MEDIA_HOST"}}},
			{kind: "exec", query: updateGlobalSQL, args: []any{"false", key}},
			{kind: "exec", query: updateRevisionSQL, args: []any{int64(11), now.Unix()}, affected: 1},
			{kind: "commit"},
		}, 11, nil},
		{"missing revision and key", []step{
			{kind: "query", query: lockGlobalRevisionSQL},
			{kind: "exec", query: insertRevisionSQL, args: []any{now.Unix()}},
			{kind: "query", query: lockGlobalKeysSQL},
			{kind: "query", query: lockNodeKeysSQL},
			{kind: "exec", query: insertGlobalSQL, args: []any{key, "false"}},
			{kind: "exec", query: updateRevisionSQL, args: []any{int64(1), now.Unix()}, affected: 1},
			{kind: "commit"},
		}, 1, nil},
		{"revision failure rolls back value and sanitizes error", []step{
			{kind: "query", query: lockGlobalRevisionSQL, data: [][]driver.Value{{int64(10)}}},
			{kind: "query", query: lockGlobalKeysSQL},
			{kind: "query", query: lockNodeKeysSQL},
			{kind: "exec", query: insertGlobalSQL, args: []any{key, "false"}},
			{kind: "exec", query: updateRevisionSQL, args: []any{int64(11), now.Unix()}, err: errors.New("unsafe diagnostic")},
			{kind: "rollback"},
		}, 0, errGlobalSettingWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, append([]step{{kind: "begin"}}, tc.steps...)...)
			item, revision, err := s.PatchGlobalSetting(ctx, admin, key, json.RawMessage(`false`), now)
			if err != tc.wantErr || revision != tc.revision {
				t.Fatalf("got revision %d and error %v; want %d and %v", revision, err, tc.revision, tc.wantErr)
			}
			if err == nil && item != (GlobalSetting{key, false}) {
				t.Fatal("expected projected bool")
			}
		})
	}
}

func TestValidateGlobalSettingPatchFailClosed(t *testing.T) {
	for _, tc := range []struct {
		key, json string
		wantErr   error
	}{
		{"MOTION_DETECTION_ENABLED", `true`, nil},
		{"MOTION_DEBUG_LOG", `false`, nil},
		{"MOTION_COOLDOWN_SECONDS", `0`, nil},
		{"NOTIFY_JOB_RETENTION_DAYS", `7`, nil},
		{"NOTIFY_JOB_RETENTION_DAYS", `-1`, ErrInvalidGlobalSettingValue},
		{"MOTION_COOLDOWN_SECONDS", `1.2`, ErrInvalidGlobalSettingValue},
		{"MOTION_COOLDOWN_SECONDS", `9223372036854775808`, ErrInvalidGlobalSettingValue},
		{"MOTION_DEBUG_LOG", `null`, ErrInvalidGlobalSettingValue},
		{"MOTION_DEBUG_LOG", `"true"`, ErrInvalidGlobalSettingValue},
		{"MOTION_DEBUG_LOG", `true false`, ErrInvalidGlobalSettingValue},
		{"DB_PASSWORD", `"unsafe"`, ErrGlobalSettingNotFound},
		{"CACHE_DIR", `"/tmp"`, ErrGlobalSettingNotFound},
		{"motion_debug_log", `false`, ErrGlobalSettingNotFound},
		{"CLUSTER_ENABLED", `true`, ErrGlobalSettingNotWritable},
		{"LEASE_TTL_SECONDS", `30`, ErrGlobalSettingNotWritable},
		{"JWT_SECRET_SHARE", `"unsafe"`, ErrGlobalSettingNotWritable},
		{"SHARE_TOKEN_MAX_TTL_SECONDS", `300`, ErrGlobalSettingNotWritable},
		{"STORAGE_BACKEND", `"s3"`, ErrGlobalSettingNotWritable},
		{"INGEST_ENABLED", `true`, ErrGlobalSettingNotWritable},
	} {
		t.Run(tc.key+"/"+tc.json, func(t *testing.T) {
			// With no DB, ErrNoDB proves validation succeeded without a write.
			want := tc.wantErr
			if want == nil {
				want = ErrNoDB
			}
			_, _, err := (Store{}).PatchGlobalSetting(context.Background(), Principal{UserID: 1, Role: "admin"}, tc.key, json.RawMessage(tc.json), time.Time{})
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
	_, _, err := (Store{}).PatchGlobalSetting(context.Background(), Principal{UserID: 1, Role: "user"}, "MOTION_DEBUG_LOG", json.RawMessage(`true`), time.Time{})
	if !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected store to reject non-admin: %v", err)
	}
}
