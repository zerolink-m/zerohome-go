package store

import (
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

func TestCleanupExpiredSessions(t *testing.T) {
	now := time.Unix(1800000000, 900000000)
	setting := func(key, value string) step {
		s := step{kind: "query", query: cleanupSettingSQL, args: []any{key}}
		if value != "" {
			s.data = [][]driver.Value{{key, []byte(value)}}
		}
		return s
	}
	cluster := func(value string) step { return setting("CLUSTER_ENABLED", value) }
	cleanup := func(value string) step { return setting("SESSION_CLEANUP_ENABLED", value) }
	batch := step{kind: "exec", query: `DELETE FROM sessions WHERE last_seen <= ? ORDER BY last_seen, id LIMIT 500`, args: []any{int64(1800000000 - 30*86400)}, affected: 500}
	failure := errors.New("synthetic failure")
	failedBatch := batch
	failedBatch.err = failure
	failedRead := cleanup("")
	failedRead.err = failure
	rollback := step{kind: "rollback"}
	for _, tc := range []struct {
		name  string
		steps []step
		want  error
	}{
		{"cluster", []step{cluster("true"), rollback}, nil},
		{"unknown cluster", []step{cluster(""), rollback}, nil},
		{"missing flag", []step{cluster("false"), cleanup(""), rollback}, nil},
		{"disabled", []step{cluster("false"), cleanup("false"), rollback}, nil},
		{"string not boolean", []step{cluster("false"), cleanup(`"true"`), rollback}, nil},
		{"read failure", []step{cluster("false"), failedRead, rollback}, failure},
		{"delete failure", []step{cluster("false"), cleanup("true"), failedBatch, rollback}, failure},
		{"one full batch", []step{cluster("false"), cleanup("true"), batch, {kind: "commit"}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t, append([]step{{kind: "begin"}}, tc.steps...)...)
			if err := s.CleanupExpiredSessions(t.Context(), now); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}
