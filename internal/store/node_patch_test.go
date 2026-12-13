package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestPatchNodeSettingsTransaction(t *testing.T) {
	now := time.Unix(100, 0)
	admin := Principal{UserID: 1, Role: "admin"}
	base := []step{
		{kind: "begin"},
		{kind: "exec", query: ensureNodeRevisionSQL, args: []any{now.Unix()}},
		{kind: "query", query: lockNodeRevisionSQL, data: [][]driver.Value{{int64(7)}}},
		{kind: "query", query: lockPatchNodeSQL, args: []any{"node-a"}, data: [][]driver.Value{{"node-a"}}},
		{kind: "query", query: lockNodeSettingsSQL, args: []any{"node-a"}, data: [][]driver.Value{
			{"INGEST_STALL_SECONDS", []byte(`10`)}, {"CACHE_DIR", []byte(`"caching"`)},
			{"JWT_SECRET_SESSION", []byte(`"not-public"`)}, {"FUTURE_SETTING", []byte(`"not-public"`)},
		}},
		{kind: "query", query: lockGlobalSettingsSQL},
		{kind: "query", query: lockCapabilitiesSQL, args: []any{"node-a"}},
	}
	rollback, commit := step{kind: "rollback"}, step{kind: "commit"}
	insert := step{kind: "exec", query: insertNodeSettingSQL, args: []any{"node-a", "INGEST_MAX_BUFFER_BYTES", "9007199254740993"}}
	update := step{kind: "exec", query: updateNodeSettingSQL, args: []any{"1.25", "node-a", "INGEST_STALL_SECONDS"}}
	revision := step{kind: "exec", query: updateNodeRevisionSQL, args: []any{int64(8), now.Unix()}, affected: 1}
	failedWrite := revision
	failedWrite.err = errors.New("revision write failed")
	invalidGlobal := base[5]
	invalidGlobal.data = [][]driver.Value{{"CLUSTER_ENABLED", []byte(`true`)}, {"LEASE_TTL_SECONDS", []byte(`11`)}}
	missingNode := base[3]
	missingNode.data = nil
	patch := map[string]any{"INGEST_MAX_BUFFER_BYTES": json.Number("9007199254740993"), "INGEST_STALL_SECONDS": json.Number("1.25")}
	for _, tc := range []struct {
		name     string
		patch    map[string]any
		steps    []step
		wantErr  error
		wantJSON string
	}{
		{"insert and update", patch, append(base, insert, update, revision, commit), nil, `{"CACHE_DIR":"caching","INGEST_MAX_BUFFER_BYTES":9007199254740993,"INGEST_STALL_SECONDS":1.25}`},
		{"empty patch", nil, append(base, revision, commit), nil, `{"CACHE_DIR":"caching","INGEST_STALL_SECONDS":10}`},
		{"unchanged patch", map[string]any{"INGEST_STALL_SECONDS": json.Number("10")}, append(base,
			step{kind: "exec", query: updateNodeSettingSQL, args: []any{"10", "node-a", "INGEST_STALL_SECONDS"}}, revision, commit), nil, `{"CACHE_DIR":"caching","INGEST_STALL_SECONDS":10}`},
		{"unknown key", map[string]any{"JWT_SECRET_SESSION": "not-public"}, append(base[:4:4], rollback), ErrUnknownNodeSetting, ""},
		{"mixed writable and coupled", map[string]any{"INGEST_STALL_SECONDS": json.Number("1"), "CLUSTER_MEDIA_PORT": json.Number("4700")}, append(base[:4:4], rollback), ErrNodeSettingNotWritable, ""},
		{"invalid value", map[string]any{"INGEST_MAX_BUFFER_BYTES": true}, append(base[:4:4], rollback), ErrInvalidNodeConfiguration, ""},
		{"missing node", patch, append(base[:3:3], missingNode, rollback), ErrNodeNotFound, ""},
		{"invalid stored configuration", patch, append(base[:5:5], invalidGlobal, rollback), ErrInvalidNodeConfiguration, ""},
		{"revision failure rolls back edits", patch, append(base, insert, update, failedWrite, rollback), failedWrite.err, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, tc.steps...)
			settings, rev, err := s.PatchNodeSettings(context.Background(), admin, "node-a", tc.patch, now)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got error %v, want %v", err, tc.wantErr)
			}
			if err != nil {
				if settings != nil || rev != 0 {
					t.Fatalf("failed transaction returned settings %v at revision %d", settings, rev)
				}
				return
			}
			got, err := json.Marshal(settings)
			if err != nil || string(got) != tc.wantJSON || rev != 8 {
				t.Fatalf("got %s at revision %d (marshal error %v), want %s at revision 8", got, rev, err, tc.wantJSON)
			}
		})
	}
	if _, _, err := (Store{}).PatchNodeSettings(context.Background(), Principal{UserID: 1, Role: "user"}, "node-a", nil, now); err != ErrForbidden {
		t.Fatalf("non-admin write: %v", err)
	}
}

func TestValidateNodeSettingsPatch(t *testing.T) {
	for _, tc := range []struct {
		key   string
		value any
		want  error
	}{
		{"INGEST_MAX_BUFFER_BYTES", json.Number("9223372036854775807"), nil},
		{"INGEST_MAX_BUFFER_BYTES", json.Number("9223372036854775808"), ErrInvalidNodeConfiguration},
		{"INGEST_MAX_BUFFER_BYTES", json.Number("1.0"), ErrInvalidNodeConfiguration},
		{"INGEST_MAX_BUFFER_BYTES", json.Number("1e0"), ErrInvalidNodeConfiguration},
		{"INGEST_HUB_WAIT_SECONDS", json.Number("0"), nil},
		{"INGEST_STALL_SECONDS", json.Number("1.25e1"), nil},
		{"INGEST_STALL_SECONDS", json.Number("1e309"), ErrInvalidNodeConfiguration},
		{"INGEST_STALL_SECONDS", "1.25", ErrInvalidNodeConfiguration},
		{"INGEST_STALL_SECONDS", nil, ErrInvalidNodeConfiguration},
		{"INGEST_STALL_SECONDS", []any{}, ErrInvalidNodeConfiguration},
		{"NODE_ADDRESS", "example", ErrNodeSettingNotWritable},
		{"CLUSTER_MEDIA_HOST", "localhost", ErrNodeSettingNotWritable},
		{"WEBRTC_PUBLIC_IP", "", ErrNodeSettingNotWritable},
		{"WEBRTC_UDP_PORT_MIN", json.Number("1234"), ErrNodeSettingNotWritable},
		{"WEBRTC_UDP_PORT_MAX", json.Number("1235"), ErrNodeSettingNotWritable},
		{"INGEST_RESTART_MIN_MINUTES", json.Number("30"), ErrNodeSettingNotWritable},
		{"INGEST_RESTART_MAX_MINUTES", json.Number("60"), ErrNodeSettingNotWritable},
		{"FFMPEG_BINARY", "/bin/other", ErrNodeSettingNotWritable},
		{"INGEST_REGISTRY_DIR", "/var/run", ErrNodeSettingNotWritable},
		{"ingest_stall_seconds", json.Number("10"), ErrUnknownNodeSetting},
		{"STORAGE_BACKEND", "local", ErrUnknownNodeSetting},
	} {
		if _, _, got := validateNodeSettingsPatch(map[string]any{tc.key: tc.value}); got != tc.want {
			t.Errorf("%s=%v: got %v, want %v", tc.key, tc.value, got, tc.want)
		}
	}
}

func TestPatchNodeCapabilitiesTransaction(t *testing.T) {
	now := time.Unix(100, 0)
	admin := Principal{UserID: 1, Role: "admin"}
	base := []step{
		{kind: "begin"},
		{kind: "exec", query: ensureNodeRevisionSQL, args: []any{now.Unix()}},
		{kind: "query", query: lockNodeRevisionSQL, data: [][]driver.Value{{int64(7)}}},
		{kind: "query", query: lockPatchNodeSQL, args: []any{"node-a"}, data: [][]driver.Value{{"node-a"}}},
		{kind: "query", query: lockNodeSettingsSQL, args: []any{"node-a"}},
		{kind: "query", query: lockGlobalSettingsSQL},
		{kind: "query", query: lockCapabilitiesSQL, args: []any{"node-a"}, data: [][]driver.Value{{"motion", true}, {"hls", false}}},
	}
	rollback, commit := step{kind: "rollback"}, step{kind: "commit"}
	update := step{kind: "exec", query: `UPDATE node_capabilities SET enabled = ?, capacity = ? WHERE node_id = ? AND capability = ?`, args: []any{false, int64(0), "node-a", "motion"}}
	revision := step{kind: "exec", query: updateNodeRevisionSQL, args: []any{int64(8), now.Unix()}, affected: 1}
	readUpdated := step{kind: "query", query: readPatchedCapabilitiesSQL, args: []any{"node-a"}, data: [][]driver.Value{{"hls", false, false, nil}, {"motion", true, false, int64(0)}}}
	readUnchanged := step{kind: "query", query: readPatchedCapabilitiesSQL, args: []any{"node-a"}, data: [][]driver.Value{{"hls", false, false, nil}, {"motion", true, true, int64(5)}}}
	failedWrite := revision
	failedWrite.err = errors.New("write failed")
	invalidGlobal := base[5]
	invalidGlobal.data = [][]driver.Value{{"LEASE_TTL_SECONDS", []byte(`12`)}}
	missingNode := base[3]
	missingNode.data = nil
	motion := NodeCapabilityPolicy{"motion", map[string]any{"enabled": false, "capacity": json.Number("0")}}
	reset := NodeCapabilityPolicy{"hls", map[string]any{"capacity": nil}}
	unknown := &UnknownNodeCapabilitiesError{[]string{"a", "z"}}
	unsupported := &InvalidNodeCapabilityPolicyError{"hls", "Capability is not supported or enabled is invalid"}
	for _, tc := range []struct {
		name     string
		policies []NodeCapabilityPolicy
		steps    []step
		wantErr  error
	}{
		{"persist zero and null capacity", []NodeCapabilityPolicy{motion, reset}, append(base, update,
			step{kind: "exec", query: `UPDATE node_capabilities SET capacity = ? WHERE node_id = ? AND capability = ?`, args: []any{nil, "node-a", "hls"}}, revision, readUpdated, commit), nil},
		{"empty patch still bumps revision", nil, append(base, revision, readUnchanged, commit), nil},
		{"empty policy still bumps revision", []NodeCapabilityPolicy{{Name: "motion"}}, append(base, revision, readUnchanged, commit), nil},
		{"unknown capabilities take precedence", []NodeCapabilityPolicy{motion, {"hls", map[string]any{"supported": true}}, {Name: "z"}, {Name: "a"}}, append(base, rollback), unknown},
		{"unsupported enablement is atomic", []NodeCapabilityPolicy{motion, {"hls", map[string]any{"enabled": true}}}, append(base, rollback), unsupported},
		{"missing node rolls back", []NodeCapabilityPolicy{motion}, append(append([]step{}, base[:3]...), missingNode, rollback), ErrNodeNotFound},
		{"invalid configuration rolls back", []NodeCapabilityPolicy{motion}, append(append([]step{}, base[:5]...), invalidGlobal, rollback), ErrInvalidNodeConfiguration},
		{"revision write failure rolls back edits", []NodeCapabilityPolicy{motion}, append(base, update, failedWrite, rollback), failedWrite.err},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, tc.steps...)
			caps, got, err := s.PatchNodeCapabilities(context.Background(), admin, "node-a", tc.policies, now)
			if !errors.Is(err, tc.wantErr) && !reflect.DeepEqual(err, tc.wantErr) {
				t.Fatalf("got error %#v, want %#v", err, tc.wantErr)
			}
			if (err == nil && got != 8) || (err != nil && got != 0) {
				t.Fatalf("unexpected revision %d with error %v", got, err)
			}
			if err != nil {
				if caps != nil {
					t.Fatalf("failed transaction returned capabilities: %#v", caps)
				}
				return
			}
			motion := caps["motion"]
			if len(caps) != 2 || !motion.Supported || motion.Capacity == nil || caps["hls"] != (NodeCapability{}) {
				t.Fatalf("incomplete capability map: %#v", caps)
			}
			if tc.name == "persist zero and null capacity" {
				if motion.Enabled || *motion.Capacity != 0 {
					t.Fatalf("expected updated motion capability, got %#v", motion)
				}
			} else if !motion.Enabled || *motion.Capacity != 5 {
				t.Fatalf("expected unchanged motion capability, got %#v", motion)
			}
		})
	}
	if _, _, err := (Store{}).PatchNodeCapabilities(context.Background(), Principal{UserID: 1, Role: "user"}, "node-a", nil, now); err != ErrForbidden {
		t.Fatalf("non-admin write: %v", err)
	}
}

func TestNodeCapabilityPolicyValidation(t *testing.T) {
	for _, tc := range []struct {
		policy map[string]any
		reason string
	}{
		{map[string]any{"supported": false}, "Invalid capability policy"},
		{map[string]any{"enabled": "true"}, "Capability is not supported or enabled is invalid"},
		{map[string]any{"enabled": nil}, "Capability is not supported or enabled is invalid"},
		{map[string]any{"capacity": true}, "Invalid capability capacity"},
		{map[string]any{"capacity": json.Number("-1")}, "Invalid capability capacity"},
		{map[string]any{"capacity": json.Number("1.0")}, "Invalid capability capacity"},
		{map[string]any{"capacity": json.Number("1e0")}, "Invalid capability capacity"},
		{map[string]any{"capacity": "0"}, "Invalid capability capacity"},
	} {
		_, err := validateNodeCapabilityPolicies([]NodeCapabilityPolicy{{"hls", tc.policy}}, map[string]bool{"hls": true})
		var invalid *InvalidNodeCapabilityPolicyError
		if !errors.As(err, &invalid) || invalid.Reason != tc.reason {
			t.Errorf("unexpected validation for %v: %v", tc.policy, err)
		}
	}
}

func TestStoredNodeConfigurationValidation(t *testing.T) {
	for _, tc := range []struct {
		global, node map[string]json.RawMessage
		valid        bool
	}{
		{nil, nil, true},
		{map[string]json.RawMessage{"CLUSTER_ENABLED": []byte(`"true"`)}, map[string]json.RawMessage{"CLUSTER_MEDIA_HOST": []byte(`"[::ffff:127.0.0.1]"`), "CLUSTER_MEDIA_PORT": []byte(`"4_700.00"`)}, true},
		{map[string]json.RawMessage{"CLUSTER_ENABLED": []byte(`true`)}, map[string]json.RawMessage{"CLUSTER_MEDIA_HOST": []byte(`"0.0.0.0"`)}, false},
		{map[string]json.RawMessage{"STORAGE_BACKEND": []byte(`"s3"`)}, nil, false},
		{map[string]json.RawMessage{"STORAGE_BACKEND": []byte(`"s3"`), "S3_BUCKET": []byte(`"bucket"`), "S3_ACCESS_KEY": []byte(`"id"`), "S3_SECRET_KEY": []byte(`"secret"`), "S3_ENDPOINT": []byte(`"http://user@bucket.local"`)}, nil, false},
		{nil, map[string]json.RawMessage{"CLUSTER_MEDIA_PORT": []byte(`65536`)}, false},
		{nil, map[string]json.RawMessage{"WEBRTC_UDP_PORT_MIN": []byte(`1.5`)}, false},
		{nil, map[string]json.RawMessage{"NODE_ADDRESS": []byte(`null`)}, false},
		{map[string]json.RawMessage{"FUTURE_SETTING": []byte(`null`)}, map[string]json.RawMessage{"JWT_SECRET_SESSION": []byte(`null`)}, true},
	} {
		if got := validStoredNodeConfiguration(tc.global, tc.node); got != tc.valid {
			t.Errorf("stored configuration validation = %v, want %v", got, tc.valid)
		}
	}
}
