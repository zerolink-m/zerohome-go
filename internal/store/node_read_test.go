package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
)

func TestNodeConfigurationProjection(t *testing.T) {
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT ` + nodeColumns + ` FROM nodes WHERE node_id = ?`, args: []any{"node-a"}, data: [][]driver.Value{{"node-a", nil, int64(3), int64(4), "5.5.2"}}},
		step{kind: "query", query: "SELECT node_id, `key`, value FROM node_settings WHERE node_id IN (?)", args: []any{"node-a"}, data: [][]driver.Value{
			{"node-a", "NODE_ADDRESS", []byte(`"camera.lan"`)}, {"node-a", "WEBRTC_UDP_PORT_MIN", []byte(`4000`)}, {"node-a", "JWT_SECRET_SESSION", []byte(`"test-secret"`)}, {"node-a", "WEBRTC_UDP_PORT_MAX", []byte(`{"unexpected":"test-secret"}`)},
		}},
		step{kind: "query", query: `SELECT node_id, capability, supported, enabled, capacity FROM node_capabilities WHERE node_id IN (?)`, args: []any{"node-a"}, data: [][]driver.Value{{"node-a", "hls", true, false, nil}, {"node-a", "unknown", true, true, int64(10)}}},
		step{kind: "query", query: `SELECT COALESCE((SELECT revision FROM system_settings WHERE id = 1),0)`, data: [][]driver.Value{{int64(7)}}},
		step{kind: "commit"},
	)
	row, rev, err := s.ReadNodeConfiguration(context.Background(), Principal{UserID: 1, Role: "admin"}, "node-a")
	if err != nil || rev != 7 || row.ID != "node-a" || row.Address != nil || row.HeartbeatAt != 4 {
		t.Fatalf("unexpected result: %+v %d %v", row, rev, err)
	}
	if len(row.Settings) != 2 || string(row.Settings["NODE_ADDRESS"]) != `"camera.lan"` || string(row.Settings["WEBRTC_UDP_PORT_MIN"]) != "4000" {
		t.Fatalf("invalid projection: %v", row.Settings)
	}
	if cap, ok := row.Capabilities["hls"]; len(row.Capabilities) != 1 || !ok || !cap.Supported || cap.Enabled || cap.Capacity != nil {
		t.Fatalf("invalid capabilities: %v", row.Capabilities)
	}
}

func TestNodeListCountsBeforePaging(t *testing.T) {
	s := testStore(t,
		step{kind: "begin"},
		step{kind: "query", query: `SELECT COUNT(*) FROM nodes WHERE version = ?`, args: []any{"5.5.2"}, data: [][]driver.Value{{int64(10)}}},
		step{kind: "query", query: `SELECT ` + nodeColumns + ` FROM nodes WHERE version = ? ORDER BY node_id ASC LIMIT ? OFFSET ?`, args: []any{"5.5.2", int64(1), int64(2)}, data: [][]driver.Value{{"node-c", nil, int64(3), int64(4), "5.5.2"}}},
		step{kind: "query", query: "SELECT node_id, `key`, value FROM node_settings WHERE node_id IN (?)", args: []any{"node-c"}},
		step{kind: "query", query: `SELECT node_id, capability, supported, enabled, capacity FROM node_capabilities WHERE node_id IN (?)`, args: []any{"node-c"}},
		step{kind: "commit"},
	)
	page, total, err := s.ListNodeConfigurations(context.Background(), Principal{UserID: 1, Role: "admin"}, RuntimeQuery{Limit: 1, Offset: 2, Sort: []filtering.SortTerm{{Field: "node_id"}}, Search: []listquery.SearchTerm{{Field: "version", Method: "equals", Value: "5.5.2"}}})
	if err != nil || len(page) != 1 || total != 10 || page[0].ID != "node-c" || page[0].Capabilities == nil || page[0].Settings == nil {
		t.Fatalf("bad page: %+v, total %d, error %v", page, total, err)
	}
}

func TestNodesAccessAndBoundQuery(t *testing.T) {
	ctx := context.Background()
	if _, _, err := (Store{}).ListNodeConfigurations(ctx, Principal{UserID: 7, Role: "user"}, RuntimeQuery{}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("unauthorized list: %v", err)
	}
	if _, _, err := (Store{}).ReadNodeConfiguration(ctx, Principal{Role: "admin"}, "node-a"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("anonymous read: %v", err)
	}
	_, _, _, err := nodeQuerySQL(RuntimeQuery{Sort: []filtering.SortTerm{{Field: "node_id; drop table"}}})
	if !errors.Is(err, ErrInvalidSort) {
		t.Fatalf("invalid sort: %v", err)
	}
	where, order, args, err := nodeQuerySQL(RuntimeQuery{Sort: []filtering.SortTerm{{Field: "version", Desc: true}}, Search: []listquery.SearchTerm{{Field: "address", Method: "equals", Value: "a'"}}})
	if err != nil || where != " WHERE address = ?" || order != " ORDER BY version DESC" || len(args) != 1 || args[0] != "a'" {
		t.Fatalf("unexpected predicates: %q %q %v %v", where, order, args, err)
	}
}
