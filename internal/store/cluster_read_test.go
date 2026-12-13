package store

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

var clusterTestAdmin = Principal{UserID: 1, Role: "admin"}

const clusterSettingsTestQuery = "SELECT `key`, value FROM global_settings WHERE CAST(`key` AS BINARY) IN ('CLUSTER_ENABLED', 'NODE_HEARTBEAT_INTERVAL_SECONDS')"

func TestClusterReadDisabledAvoidsClusterTables(t *testing.T) {
	s := testStore(t, step{kind: "begin"}, step{kind: "query", query: clusterSettingsTestQuery}, step{kind: "commit"})
	got, err := s.ReadClusterStatus(context.Background(), clusterTestAdmin, "local", 100)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(got)
	if err != nil || string(b) != `{"node_id":"local","cluster_enabled":false,"nodes":[],"assignments":[],"unassigned":[]}` {
		t.Fatalf("disabled response = %s; %v", b, err)
	}
}

func TestClusterReadStatusSnapshot(t *testing.T) {
	const now = int64(100)
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: clusterSettingsTestQuery, data: [][]driver.Value{
			{"CLUSTER_ENABLED", []byte(`true`)}, {"NODE_HEARTBEAT_INTERVAL_SECONDS", []byte(`"2"`)},
		}},
		step{kind: "query", query: `SELECT node_id, address, heartbeat_at, capabilities, version FROM nodes ORDER BY node_id`, data: [][]driver.Value{
			{"a", "10.0.0.1:8000", now - 4, []byte(`{"ingest":true,"healthcheck":true,"webrtc":false,"extra":"SECRET"}`), "1"},
			{"b", "https://user:SECRET@host", now + 5, []byte(`{"ingest":true,"motion":"SECRET"}`), "1"},
			{"dead", nil, now - 5, []byte(`{"motion":true,"tuya_events":true}`), "1"},
		}},
		step{kind: "query", query: assignmentSelect + " ORDER BY `function`, resource_id", data: [][]driver.Value{
			{"connection_sync", int64(0), nil, int64(1), now + 10, now},
			{"ingest", int64(1), "a", int64(3), now + 20, now},
			{"ingest", int64(2), "dead", int64(1), now, now - 5},
			{"motion", int64(7), "dead", int64(1), now + 1, now},
		}},
		step{kind: "query", query: clusterIngestIDs, data: [][]driver.Value{{int64(1)}, {int64(2)}, {int64(3)}}},
		step{kind: "query", query: `SELECT node_id, capacity FROM node_capabilities WHERE capability = ? AND node_id IN (?, ?)`,
			args: []any{"ingest", "a", "b"}, data: [][]driver.Value{{"a", int64(1)}, {"b", int64(0)}}},
		step{kind: "query", query: clusterMotionIDs, data: [][]driver.Value{{int64(3)}, {int64(7)}}},
		step{kind: "commit"},
	)
	got, err := s.ReadClusterStatus(context.Background(), clusterTestAdmin, "a", now)
	if err != nil {
		t.Fatal(err)
	}
	if !got.ClusterEnabled || got.NodeID != "a" || len(got.Nodes) != 3 || len(got.Assignments) != 4 {
		t.Fatalf("unexpected snapshot %+v", got)
	}
	if a, b, dead := got.Nodes[0], got.Nodes[1], got.Nodes[2]; !a.Alive || a.HeartbeatAge != 4 || !b.Alive || b.HeartbeatAge != 0 || dead.Alive || dead.HeartbeatAge != 5 {
		t.Fatalf("unexpected heartbeat state: %+v", got.Nodes)
	}
	if missingOwner, live, expired := got.Assignments[0], got.Assignments[1], got.Assignments[2]; !missingOwner.Expired || missingOwner.ExpiresIn != 10 || live.Expired || live.ExpiresIn != 20 || !expired.Expired || expired.ExpiresIn != 0 {
		t.Fatalf("unexpected lease state: %+v", got.Assignments)
	}
	want := []ClusterUnassigned{{"ingest", 2, "capacity_exhausted"}, {"ingest", 3, "capacity_exhausted"}, {"motion", 3, "no_capable_node"}, {"healthcheck", 0, "unowned"}}
	if !reflect.DeepEqual(got.Unassigned, want) {
		t.Fatalf("unassigned = %+v, want %+v", got.Unassigned, want)
	}
	b, _ := json.Marshal(got)
	if strings.Contains(string(b), "SECRET") || strings.Contains(string(b), "holder") || got.Nodes[1].Address != nil || !strings.Contains(string(b), `"webrtc":false`) {
		t.Fatalf("unexpected public fields: %s", b)
	}
}

func TestClusterReadSelectorFailureAndAbsentCapacity(t *testing.T) {
	s := testStore(t, step{kind: "begin"},
		step{kind: "query", query: clusterSettingsTestQuery, data: [][]driver.Value{{"CLUSTER_ENABLED", []byte(`true`)}}},
		step{kind: "query", query: `SELECT node_id, address, heartbeat_at, capabilities, version FROM nodes ORDER BY node_id`, data: [][]driver.Value{{"a", nil, int64(80), []byte(`{"motion":true}`), "1"}}},
		step{kind: "query", query: assignmentSelect + " ORDER BY `function`, resource_id"},
		step{kind: "query", query: clusterIngestIDs, err: errors.New("selector unavailable")},
		step{kind: "query", query: clusterMotionIDs, data: [][]driver.Value{{int64(7)}}},
		step{kind: "query", query: `SELECT node_id, capacity FROM node_capabilities WHERE capability = ? AND node_id IN (?)`, args: []any{"motion", "a"}},
		step{kind: "commit"},
	)
	got, err := s.ReadClusterStatus(context.Background(), clusterTestAdmin, "a", 100)
	if err != nil || !reflect.DeepEqual(got.Unassigned, []ClusterUnassigned{{"motion", 7, "unowned"}}) {
		t.Fatalf("unassigned = %+v; %v", got.Unassigned, err)
	}
}

func TestClusterReadAssignments(t *testing.T) {
	ctx := context.Background()
	const where = " WHERE CAST(`owner_node_id` AS CHAR) NOT LIKE ? ESCAPE '=' AND `function` = ?"
	args := []any{`%=%=_\==%`, "ingest"}
	data := [][]driver.Value{{"ingest", int64(7), "node", int64(3), int64(200), int64(100)}}
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT COUNT(*) FROM assignments` + where, args: args, data: [][]driver.Value{{int64(4)}}},
		step{kind: "query", query: assignmentSelect + where + " ORDER BY `expires_at` DESC, `resource_id` ASC, id ASC LIMIT ? OFFSET ?",
			args: append(args, int64(1), int64(2)), data: data},
		step{kind: "commit"},
		step{kind: "query", query: assignmentSelect + " WHERE `function` = ? AND resource_id = ?", args: []any{"ingest", int64(7)}, data: data},
		step{kind: "query", query: assignmentSelect + " WHERE `function` = ? AND resource_id = ?", args: []any{"ingest", int64(-1)}},
	)
	q := RuntimeQuery{Limit: 1, Offset: 2,
		Sort:   []filtering.SortTerm{{Field: "expires_at", Desc: true}, {Field: "resource_id"}},
		Search: []listquery.SearchTerm{{Field: "owner_node_id", Method: "exclude", Value: `%_\=`}, {Field: "function", Method: "exactly", Value: "ingest"}},
	}
	rows, total, err := s.ListAssignments(ctx, clusterTestAdmin, q)
	if err != nil || total != 4 || len(rows) != 1 || rows[0].ResourceID != 7 {
		t.Fatalf("assignment page = %+v (total %d); %v", rows, total, err)
	}
	one, err := s.GetAssignment(ctx, clusterTestAdmin, "ingest", 7)
	if err != nil || !reflect.DeepEqual(one, rows[0]) {
		t.Fatalf("assignment item = %+v; %v", one, err)
	}
	if _, err := s.GetAssignment(ctx, clusterTestAdmin, "ingest", -1); !errors.Is(err, ErrAssignmentNotFound) {
		t.Fatalf("missing assignment = %v", err)
	}
}

func TestClusterReadRejectsUnauthorizedAndPrivateColumns(t *testing.T) {
	ctx := context.Background()
	p := Principal{UserID: 5, Role: "user"}
	if _, err := (Store{}).ReadClusterStatus(ctx, p, "local", 100); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cluster status: %v", err)
	}
	if _, err := (Store{}).GetAssignment(ctx, p, "ingest", 7); !errors.Is(err, ErrForbidden) {
		t.Fatalf("assignment item: %v", err)
	}
	if _, _, err := (Store{}).ListAssignments(ctx, p, RuntimeQuery{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("assignment list: %v", err)
	}
	if _, _, err := (Store{}).ListAssignments(ctx, clusterTestAdmin, RuntimeQuery{Limit: 1, Sort: []filtering.SortTerm{{Field: "holder"}}}); !errors.Is(err, ErrInvalidSort) {
		t.Fatalf("private sorting: %v", err)
	}
	if _, _, err := (Store{}).ListAssignments(ctx, clusterTestAdmin, RuntimeQuery{Limit: 1, Search: []listquery.SearchTerm{{Field: "holder", Method: "equals", Value: "x"}}}); !errors.Is(err, ErrInvalidSearch) {
		t.Fatalf("private search: %v", err)
	}
}
