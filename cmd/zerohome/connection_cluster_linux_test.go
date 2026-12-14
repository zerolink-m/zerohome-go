package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

func privateNodeDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func clusterEnv(dir, dsn string) []string {
	return []string{clusterSyncEnv + "=leased-v1", clusterNodeEnv + "=node", clusterIdentityEnv + "=" + filepath.Join(dir, "identity"), "ZEROHOME_MYSQL_DSN=" + dsn, "ZEROHOME_CONNECTION_KEY_HEX=" + strings.Repeat("ab", 32), clusterBindingsEnv + "=1:7,2:7"}
}

func TestConnectionClusterConfig(t *testing.T) {
	if cfg, err := connectionClusterConfig(nil); cfg != nil || err != nil {
		t.Fatal("default activation")
	}
	base := clusterEnv(privateNodeDir(t), "synthetic-private")
	reject := func(env []string) {
		t.Helper()
		if cfg, err := connectionClusterConfig(env); cfg != nil || err == nil || strings.Contains(err.Error(), "synthetic-private") {
			t.Fatal("unsafe configuration or diagnostics")
		}
	}
	for i := range base {
		reject(append(append([]string{}, base[:i]...), base[i+1:]...))
	}
	for _, bindings := range []string{"", "1", "1:2,1:3", "0:1", "1:-2", "01:2", "1:2,", "1:2:3", "1:9223372036854775808"} {
		reject(append(base[:len(base)-1:len(base)-1], clusterBindingsEnv+"="+bindings))
	}
	for _, conflict := range []string{tuyaSyncEnv + "=standalone-v1", telegramEnv + "=standalone-v1", stagingCLIEnableEnv + "=1", stagingClusterEnableEnv + "=1", "ZEROHOME_MEDIA_WORKER=isolated-v1", "ZEROHOME_ENABLE_SESSION_CLEANUP=1", motionRootEnv + "=/tmp", recordingRootEnv + "=/tmp", cameraMotionControlEnv + "=1", connectionDeleteEnv + "=1", switchDeleteEnv + "=1", "ZEROHOME_CLUSTER_ENABLED=1", "ZEROHOME_TUYA_HOST=synthetic-private"} {
		reject(append(base, conflict))
	}
	cfg, err := connectionClusterConfig(base)
	if err != nil || len(cfg.approved) != 2 || cfg.approved[1] != 7 || len(cfg.node.Advertisement.Capabilities) != 1 || !cfg.node.Advertisement.Capabilities["connection_sync"] {
		t.Fatal("bad effective policy")
	}
	lock, err := lockClusterDirectory(cfg.node.IdentityPath)
	if err != nil {
		t.Fatal(err)
	}
	defer lock()
	if _, err := lockClusterDirectory(cfg.node.IdentityPath); err == nil {
		t.Fatal("duplicate directory lock")
	}
}

func TestConnectionClusterMySQL(t *testing.T) {
	server := testmysql.Start(t)
	ctx, stop := context.WithTimeout(t.Context(), 25*time.Second)
	defer stop()
	if _, err := server.Admin.ExecContext(ctx, "CREATE DATABASE leased_cli"); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, "leased_cli")
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	ddl, err := os.ReadFile("../../internal/store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			exec(stmt)
		}
	}
	exec(`CREATE TABLE alembic_version(version_num VARCHAR(64))`)
	exec(`INSERT INTO alembic_version VALUES (?)`, supportedRevision)
	exec(`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255)) ENGINE=InnoDB`)
	exec(`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability)) ENGINE=InnoDB`)
	exec(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES (7,'A','B','owner@example.invalid','','user',1,1)`)
	dsn := server.DSN + "leased_cli"
	env := clusterEnv(privateNodeDir(t), dsn)
	for _, pair := range env {
		k, v, _ := strings.Cut(pair, "=")
		t.Setenv(k, v)
	}
	cfg, err := connectionClusterConfig(os.Environ())
	if err != nil {
		t.Fatal(err)
	}
	cfg.node.HeartbeatInterval = time.Second
	cfg.node.WriteTimeout = time.Second
	handler, pool, _, closeService, err := configureWithTuyaTransport(ctx, "test", dsn, nil, nil, func() tuyaTransport { panic("manual sync enabled") })
	if err != nil {
		t.Fatal(err)
	}
	defer closeService()
	for _, account := range []string{"first", "blocked", "denied"} {
		input, err := store.NewDisabledConnection("tuya_cloud", account, map[string]any{"access_id": account, "access_secret": "fixture-0123456789abcdef-extra", "endpoint": "eu", "tuya_uid": "user"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = (store.Store{DB: db}).CreateDisabledConnection(ctx, store.Principal{UserID: 7, Role: "user"}, input, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE connections SET enabled=1`)
	deny := func() tuyaTransport { panic("transport before guard") }
	for _, mode := range []string{"", "false", `"true"`} {
		if mode != "" {
			exec(`REPLACE INTO global_settings VALUES ('CLUSTER_ENABLED',?)`, mode)
		}
		if err := runConnectionCluster(ctx, pool, *cfg, deny, nil); err != errClusterSync {
			t.Fatal("accepted missing or ambiguous DB setting")
		}
	}
	exec(`REPLACE INTO global_settings VALUES ('CLUSTER_ENABLED','true')`)
	exec("INSERT INTO assignments (`function`,resource_id,owner_node_id,holder,generation,expires_at) VALUES ('connection_sync',0,'peer','other',1,UNIX_TIMESTAMP()+120)")
	for _, failure := range []bool{false, true} {
		parent, cancel := context.WithCancel(ctx)
		pending, joined := make(chan struct{}), make(chan struct{})
		transport := func() tuyaTransport {
			return tuyaTransport{"openapi.tuyaeu.com": motionRoundTrip(func(r *http.Request) (*http.Response, error) {
				if r.Header.Get("client_id") == "blocked" {
					close(pending)
					<-r.Context().Done()
					close(joined)
					return nil, r.Context().Err()
				}
				if r.Header.Get("client_id") != "first" || r.Header.Get("sign") == "" {
					t.Error("unexpected account")
					return nil, errors.New("denied")
				}
				var body string
				switch r.URL.Path {
				case "/v1.0/token":
					body = `{"access_token":"synthetic"}`
				case "/v1.0/users/user/devices":
					body = `[{"id":"Dev","uid":"user","category":"kg","name":"Lamp"}]`
				case "/v1.0/devices/Dev/specifications":
					body = `{"functions":[{"code":"switch_1","type":"Boolean"},{"code":"switch_2","type":"Boolean"}]}`
				case "/v1.0/devices/Dev/status":
					body = `[{"code":"switch_1","value":true},{"code":"switch_2","value":false}]`
				default:
					t.Error("unexpected path")
					return nil, errors.New("denied")
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"success":true,"result":` + body + `}`))}, nil
			})}
		}
		err := runConnectionCluster(parent, pool, *cfg, transport, func(life context.Context, ready startupReadiness) error {
			h := ordinaryReadiness(life, handler, pool, ready)
			probe := func(want int) {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
				if w.Code != want {
					t.Errorf("ready=%d want %d", w.Code, want)
				}
			}
			if !failure {
				probe(503)
				duplicate := *cfg
				duplicate.node.IdentityPath = filepath.Join(privateNodeDir(t), "identity")
				if err := runConnectionCluster(life, pool, duplicate, deny, nil); err != errClusterSync {
					t.Error("duplicate node admitted")
				}
				exec(`UPDATE assignments SET expires_at=0`)
			}
			select {
			case <-pending:
			case <-life.Done():
				t.Error("node stopped before sweep")
				return nil
			}
			probe(200)
			if failure {
				exec(`UPDATE global_settings SET value='false'`)
			} else {
				cancel()
			}
			<-life.Done()
			probe(503)
			return nil
		})
		cancel()
		if (failure && err != errClusterSync) || (!failure && err != nil) {
			t.Fatalf("failure=%v err=%v", failure, err)
		}
		select {
		case <-joined:
		default:
			t.Fatal("provider not joined")
		}
		if err := pool.PingContext(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var count, total int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*),(SELECT SUM(sync_revision) FROM connections) FROM switches WHERE connection_id=1 AND owner=7`).Scan(&count, &total); err != nil || count != 3 || total != 2 {
		t.Fatalf("switches=%d revisions=%d err=%v", count, total, err)
	}
}
