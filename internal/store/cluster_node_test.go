package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/identity"
)

func TestClusterNodeValidation(t *testing.T) {
	s, ctx := Store{}, context.Background()
	id := identity.Identity{NodeID: "node-a"}
	ad := ClusterNodeAdvertisement{Version: "5.5.2-go+local"}
	for _, invalid := range []identity.Identity{
		{}, {NodeID: " node-a"},
		{NodeID: "node\x00a"}, {NodeID: "\xff"}, {NodeID: strings.Repeat("é", 65)},
	} {
		if err := s.RegisterClusterNode(ctx, invalid, ad, 1); !errors.Is(err, ErrInvalidClusterNode) {
			t.Errorf("invalid identity %+v: %v", invalid, err)
		}
	}
	for _, invalid := range []ClusterNodeAdvertisement{
		{}, {Version: strings.Repeat("v", 65)}, {Version: "a/b?key=x"},
		{Version: ad.Version, Address: "https://user:pass@node.test"},
		{Version: ad.Version, Address: "https://node.test/private"},
		{Version: ad.Version, Address: strings.Repeat("a", 256)},
		{Version: ad.Version, Capabilities: map[string]bool{"motion": true, "secret_key": false}},
	} {
		if err := s.RegisterClusterNode(ctx, id, invalid, 1); !errors.Is(err, ErrInvalidClusterNode) {
			t.Errorf("invalid advertisement %+v: %v", invalid, err)
		}
	}
	if err := s.HeartbeatClusterNode(ctx, id, ad, 2, 1); !errors.Is(err, ErrInvalidClusterNode) {
		t.Errorf("heartbeat before start: %v", err)
	}
	if err := s.RegisterClusterNode(ctx, id, ad, -1); !errors.Is(err, ErrInvalidClusterNode) {
		t.Errorf("negative process start: %v", err)
	}
	if err := s.HeartbeatClusterNode(ctx, id, ad, 1, 1); !errors.Is(err, ErrNoDB) {
		t.Errorf("heartbeat without DB: %v", err)
	}
	id.Pending = true
	if err := s.HeartbeatClusterNode(ctx, id, ad, 1, 1); !errors.Is(err, ErrInvalidClusterNode) {
		t.Errorf("pending identity heartbeat: %v", err)
	}
}

func TestClusterNodeMySQL(t *testing.T) {
	dsn := os.Getenv("ZEROHOME_NODE_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set ZEROHOME_NODE_TEST_MYSQL_DSN to run against scratch MySQL")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName != "" || cfg.Net != "unix" || !filepath.IsAbs(cfg.Addr) {
		t.Fatal("node test requires an absolute Unix socket DSN without a database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	control, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := "zerohome_node_test_" + hex.EncodeToString(nonce[:])
	if _, err := control.ExecContext(ctx, `CREATE DATABASE `+schema+` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci`); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := control.ExecContext(cleanupCtx, `DROP DATABASE `+schema); err != nil {
			t.Errorf("drop scratch schema: %v", err)
		}
	}()
	cfg.DBName, cfg.ClientFoundRows = schema, false
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := Store{DB: db}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL,
 heartbeat_at BIGINT NOT NULL, capabilities JSON NOT NULL, configuration JSON NOT NULL,
 address VARCHAR(255), version VARCHAR(64) NOT NULL, INDEX (heartbeat_at)) ENGINE=InnoDB`)
	exec("CREATE TABLE assignments (owner_node_id VARCHAR(64), generation BIGINT, expires_at BIGINT, holder VARCHAR(64), motion_active BOOLEAN, transfer_node_id VARCHAR(64), transfer_expires_at BIGINT)")
	exec("INSERT INTO assignments VALUES ('Node-A', 7, 150, 'holder', TRUE, 'Node-B', 145)")

	must := func(got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("got %v; want %v", got, want)
		}
	}
	check := func(node string, start, heartbeat int64, caps, config, address, version string) {
		t.Helper()
		var gotStart, gotHeartbeat int64
		var gotCaps, gotConfig, gotVersion string
		var gotAddress sql.NullString
		if err := db.QueryRowContext(ctx, `SELECT started_at, heartbeat_at, capabilities, configuration, address, version
 FROM nodes WHERE node_id = ?`, node).Scan(&gotStart, &gotHeartbeat, &gotCaps, &gotConfig, &gotAddress, &gotVersion); err != nil {
			t.Fatal(err)
		}
		if gotStart != start || gotHeartbeat != heartbeat || gotCaps != caps || gotConfig != config ||
			gotAddress != (sql.NullString{String: address, Valid: address != ""}) || gotVersion != version {
			t.Fatalf("%s: unexpected row %d %d %s %s %+v %q", node, gotStart, gotHeartbeat, gotCaps, gotConfig, gotAddress, gotVersion)
		}
	}
	pending := identity.Identity{NodeID: "Node-A", Pending: true}
	registered := identity.Identity{NodeID: "Node-A"}
	ad := ClusterNodeAdvertisement{map[string]bool{"motion": true}, " camera.test:4700 ", "5.5.2"}
	must(s.RegisterClusterNode(ctx, registered, ad, 100), ErrClusterNodeMissing)
	must(s.HeartbeatClusterNode(ctx, registered, ad, 100, 110), ErrClusterNodeMissing)
	must(s.RegisterClusterNode(ctx, pending, ad, 100), nil)
	must(s.RegisterClusterNode(ctx, pending, ad, 100), nil) // retry after commit, before marking local identity
	check("Node-A", 100, 100, `{"motion": true}`, `{"identity_id": "Node-A"}`, "camera.test:4700", "5.5.2")
	ad = ClusterNodeAdvertisement{map[string]bool{"motion": false}, "", "5.5.2-go"}
	must(s.HeartbeatClusterNode(ctx, registered, ad, 100, 110), nil)
	must(s.HeartbeatClusterNode(ctx, registered, ad, 100, 110), nil) // changed-rows mode returns zero
	must(s.HeartbeatClusterNode(ctx, registered, ad, 100, 109), ErrClusterNodeStale)
	must(s.RegisterClusterNode(ctx, pending, ad, 109), ErrClusterNodeStale)
	check("Node-A", 100, 110, `{"motion": false}`, `{"identity_id": "Node-A"}`, "", "5.5.2-go")
	must(s.RegisterClusterNode(ctx, identity.Identity{NodeID: "node-a", Pending: true}, ad, 120), ErrClusterNodeIdentity)
	must(s.RegisterClusterNode(ctx, registered, ad, 120), nil)
	must(s.HeartbeatClusterNode(ctx, registered, ad, 100, 130), ErrClusterNodeStale)
	check("Node-A", 120, 120, `{"motion": false}`, `{"identity_id": "Node-A"}`, "", "5.5.2-go")
	exec(`UPDATE nodes SET configuration = '{"legacy":true}' WHERE node_id = 'Node-A'`)
	must(s.HeartbeatClusterNode(ctx, registered, ad, 120, 130), ErrClusterNodeIdentity)
	must(s.RegisterClusterNode(ctx, registered, ad, 130), nil)
	check("Node-A", 130, 130, `{"motion": false}`, `{"legacy": true, "identity_id": "Node-A"}`, "", "5.5.2-go")
	for _, marker := range []string{`"node-a"`, `"other"`, `123`} {
		exec(`UPDATE nodes SET configuration = ? WHERE node_id = 'Node-A'`, `{"identity_id":`+marker+`}`)
		must(s.RegisterClusterNode(ctx, pending, ad, 140), ErrClusterNodeIdentity)
		must(s.HeartbeatClusterNode(ctx, registered, ad, 130, 141), ErrClusterNodeIdentity)
		check("Node-A", 130, 130, `{"motion": false}`, `{"identity_id": `+marker+`}`, "", "5.5.2-go")
	}
	exec(`DELETE FROM nodes WHERE node_id = 'Node-A'`)
	must(s.HeartbeatClusterNode(ctx, registered, ad, 130, 150), ErrClusterNodeMissing)
	must(s.RegisterClusterNode(ctx, registered, ad, 150), ErrClusterNodeMissing)

	// Collation-equivalent IDs race for one slot, but cannot take over the
	// winner's identity. Both workers start from a missing row.
	type outcome struct {
		id  string
		err error
	}
	start := make(chan struct{})
	done := make(chan outcome, 2)
	for _, node := range []string{"Race-Node", "race-node"} {
		go func(node string) {
			<-start
			done <- outcome{node, s.RegisterClusterNode(ctx, identity.Identity{NodeID: node, Pending: true}, ClusterNodeAdvertisement{Version: "v1"}, 200)}
		}(node)
	}
	close(start)
	a, b := <-done, <-done
	if a.err != nil {
		a, b = b, a
	}
	must(a.err, nil)
	must(b.err, ErrClusterNodeIdentity)
	check(a.id, 200, 200, `{}`, `{"identity_id": "`+a.id+`"}`, "", "v1")

	// A heartbeat from the earlier start may win the lock first, but it
	// cannot overwrite the restart if it arrives after the new start commits.
	racingID := identity.Identity{NodeID: a.id}
	start = make(chan struct{})
	heartbeatDone, registerDone := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		heartbeatDone <- s.HeartbeatClusterNode(ctx, racingID, ad, 200, 210)
	}()
	go func() {
		<-start
		registerDone <- s.RegisterClusterNode(ctx, racingID, ClusterNodeAdvertisement{Version: "v2"}, 220)
	}()
	close(start)
	if err := <-heartbeatDone; err != nil {
		must(err, ErrClusterNodeStale)
	}
	must(<-registerDone, nil)
	check(a.id, 220, 220, `{}`, `{"identity_id": "`+a.id+`"}`, "", "v2")

	var untouched int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM assignments WHERE owner_node_id = 'Node-A'
 AND generation = 7 AND expires_at = 150 AND holder = 'holder' AND motion_active = TRUE
 AND transfer_node_id = 'Node-B' AND transfer_expires_at = 145`).Scan(&untouched); err != nil || untouched != 1 {
		t.Fatalf("assignment changed: count=%d, err=%v", untouched, err)
	}
}
