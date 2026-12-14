package connections

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestFactoryGuards(t *testing.T) {
	repo := store.ConnectionSync{Store: store.Store{DB: new(sql.DB)}}
	approved := map[int64]int64{1: 7}
	for _, tr := range []http.RoundTripper{nil, transport(nil)} {
		repo.Transport = tr
		if _, err := NewFactory("node", repo, approved, time.Second); err == nil {
			t.Fatal("accepted missing transport")
		}
	}
	repo.Transport = transport(func(*http.Request) (*http.Response, error) { panic("unexpected request") })
	for _, bad := range []map[int64]int64{nil, {0: 7}, {1: -1}} {
		if _, err := NewFactory("node", repo, bad, time.Second); err == nil {
			t.Fatal("accepted invalid approval")
		}
	}
	factory, err := NewFactory("node", repo, approved, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	lease := store.ClusterLease{Function: "connection_sync", OwnerNodeID: "node", Holder: "process", Generation: 1}
	if _, err = factory(t.Context(), lease); !errors.Is(err, worker.ErrFenced) {
		t.Fatalf("unconfirmed grant: %v", err)
	}
	lease.ResourceID = 1
	if _, err = factory(t.Context(), lease); !errors.Is(err, store.ErrInvalidClusterLease) {
		t.Fatalf("non-global grant: %v", err)
	}
}

func TestRunNodeMySQL(t *testing.T) {
	server := testmysql.Start(t)
	if _, err := server.Admin.Exec(`CREATE DATABASE inventory`); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, "inventory")
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	ddl, err := os.ReadFile("../../store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for q := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(q) != "" {
			exec(q)
		}
	}
	exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255)) ENGINE=InnoDB`)
	exec(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	exec(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES (7,'A','B','owner@example.test','','user',1,1)`)
	t.Setenv("ZEROHOME_CONNECTION_KEY_HEX", strings.Repeat("ab", 32))
	repo := store.ConnectionSync{Store: store.Store{DB: db}}
	for _, name := range []string{"disabled", "wrong-owner", "other-provider", "plaintext", "unapproved", "allowed"} {
		input, err := store.NewDisabledConnection("tuya_cloud", name, map[string]any{"endpoint": "eu", "access_id": name, "access_secret": "synthetic-0123456789abcdef", "tuya_uid": "user"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = repo.CreateDisabledConnection(t.Context(), store.Principal{UserID: 7, Role: "user"}, input, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE connections SET enabled=1 WHERE id<>1`)
	exec(`UPDATE connections SET provider='TUYA_CLOUD' WHERE id=3`)
	exec(`UPDATE connection_credentials SET credentials=JSON_OBJECT('access_secret','plain') WHERE connection_id=4`)
	pending, canceled := make(chan struct{}), make(chan struct{})
	var tokens atomic.Int32
	repo.Transport = transport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("client_id") != "allowed" || r.Header.Get("sign") == "" || r.URL.Host != "openapi.tuyaeu.com" || r.Method != "GET" {
			t.Error("unauthorized provider call")
			return nil, errors.New("denied")
		}
		var result string
		switch r.URL.Path {
		case "/v1.0/token":
			if tokens.Add(1) == 2 {
				close(pending)
				<-r.Context().Done()
				close(canceled)
				return nil, r.Context().Err()
			}
			result = `{"access_token":"synthetic"}`
		case "/v1.0/users/user/devices":
			result = `[{"id":"Dev","uid":"user","category":"kg","name":"Lamp"}]`
		case "/v1.0/devices/Dev/specifications":
			result = `{"functions":[{"code":"switch_1","type":"Boolean"},{"code":"switch_2","type":"Boolean"}]}`
		case "/v1.0/devices/Dev/status":
			result = `[{"code":"switch_1","value":true},{"code":"switch_2","value":false}]`
		default:
			t.Error("unexpected request")
			return nil, errors.New("denied")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"success":true,"result":` + result + `}`))}, nil
	})
	approved := map[int64]int64{1: 7, 2: 8, 3: 7, 4: 7, 6: 7}
	factory, err := NewFactory("node", repo, approved, 1100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	approved[2] = 7
	approved[5] = 7
	delete(approved, 6)
	node := runtime.NodeConfig{IdentityPath: filepath.Join(t.TempDir(), "identity"), NodeID: "node", Advertisement: store.ClusterNodeAdvertisement{Version: "test", Capabilities: map[string]bool{"connection_sync": true}}, HeartbeatInterval: time.Second, WriteTimeout: time.Second, ReconcileInterval: 50 * time.Millisecond, SnapshotTimeout: time.Second, TTL: 8 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runtime.RunNode(ctx, db, node, map[string]runtime.Factory{"connection_sync": factory}) }()
	select {
	case <-pending:
	case err := <-done:
		t.Fatalf("early exit: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	exec("UPDATE assignments SET generation=generation+1 WHERE `function`='connection_sync' AND resource_id=0")
	select {
	case err := <-done:
		if !errors.Is(err, worker.ErrLeaseLost) {
			t.Fatalf("lease loss: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-canceled:
	default:
		t.Fatal("did not join canceled provider request")
	}
	var revision, total, switches int
	if err := db.QueryRow(`SELECT sync_revision,(SELECT SUM(sync_revision) FROM connections),(SELECT COUNT(*) FROM switches WHERE owner=7 AND connection_id=6) FROM connections WHERE id=6 AND status='online'`).Scan(&revision, &total, &switches); err != nil || revision != 1 || total != 1 || switches != 3 {
		t.Fatalf("revision=%d total=%d switches=%d err=%v", revision, total, switches, err)
	}
}
