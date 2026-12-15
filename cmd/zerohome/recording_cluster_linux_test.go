package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

func recordingNodeEnv(root, identity string) []string {
	return []string{recordingClusterEnv + "=leased-pipe-v1", recordingBindingsEnv + "=7:9,2:3", recordingRootEnv + "=" + root, clusterIdentityEnv + "=" + identity, clusterNodeEnv + "=node", "ZEROHOME_MYSQL_DSN=synthetic"}
}

func TestRecordingClusterConfig(t *testing.T) {
	env := recordingNodeEnv("/private", "/node/id")
	c, err := recordingClusterConfig(env)
	if err != nil || !slices.Equal(c.ids, []int64{7, 2}) || c.owners[7] != 9 || c.owners[2] != 3 || len(c.node.Advertisement.Capabilities) != 1 || !c.node.Advertisement.Capabilities["ingest"] {
		t.Fatal("wrong bindings", err)
	}
	if handled, err := dispatchRecordingCluster(env[2:], false); handled || err != nil {
		t.Fatal("implicit activation")
	}
	for i := range env {
		if _, err := recordingClusterConfig(slices.Delete(slices.Clone(env), i, i+1)); err == nil {
			t.Fatalf("accepted missing field %d", i)
		}
	}
	for _, extra := range []string{"ZEROHOME_MEDIA_WORKER=1", clusterSyncEnv + "=leased-v1", env[0], "ZEROHOME_STAGING_CLUSTER=1", "ZEROHOME_CLUSTER_RECORDING_PIPE=4"} {
		if _, err := recordingClusterConfig(append(env, extra)); err == nil {
			t.Fatal(extra)
		}
	}
	for _, bad := range []string{"", "1:0", "01:3", "2:3,2:4", "1:+3", "4294967296:1", "1:1,", "1:2:3"} {
		env[1] = recordingBindingsEnv + "=" + bad
		if _, err := recordingClusterConfig(env); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestRecordingClusterPipes(t *testing.T) {
	if mode := os.Getenv("PIPE_TEST_CHILD"); mode != "" {
		pipes, err := recordingPipes(3, 2)
		if mode != "valid" {
			if err == nil {
				t.Fatal("accepted unsafe pipe")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		defer closeRecordingPipes(pipes)
		source := recordingSource(pipes[0])
		h := ingest.New(0, 0)
		gen := h.Reset(nil)
		ctx, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer stop()
		if err := source(ctx, h, gen); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		if err := source(t.Context(), h, h.Reset(nil)); err != errRecordingCluster {
			t.Fatal("reused pipe")
		}
		return
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	s, v, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defer v.Close()
	for mode, files := range map[string][]*os.File{"valid": {r, s}, "alias": {r, r}, "writer": {r, v}, "extra": {r, s, w}, "missing": {r}} {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRecordingClusterPipes$")
		cmd.Env = []string{"PIPE_TEST_CHILD=" + mode, "GORACE=atexit_sleep_ms=0", "GOMAXPROCS=2"}
		cmd.ExtraFiles = files
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v %s", mode, err, out)
		}
	}
}

func TestRecordingClusterMySQL(t *testing.T) {
	server := testmysql.Start(t)
	if _, err := server.Admin.Exec("CREATE DATABASE recorder_test"); err != nil {
		t.Fatal(err)
	}
	db := server.Open(t, "recorder_test")
	execSQL := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), q, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{
		`CREATE TABLE alembic_version(version_num VARCHAR(64))`,
		"CREATE TABLE global_settings (`key` VARCHAR(64) PRIMARY KEY,value JSON)", "INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','true')",
		`CREATE TABLE users(id INT PRIMARY KEY,allowrecord INT)`, `INSERT INTO users VALUES (9,1),(8,1)`,
		`CREATE TABLE cams(id INT PRIMARY KEY,owner INT,enabled INT,connection_resource_id INT,address VARCHAR(64),record INT,record_type VARCHAR(32),record_metadata JSON)`,
		`CREATE TABLE nodes (node_id VARCHAR(64) PRIMARY KEY, started_at BIGINT NOT NULL, heartbeat_at BIGINT NOT NULL, capabilities JSON, configuration JSON, version VARCHAR(64), address VARCHAR(255))`,
		"CREATE TABLE camera_assignment_locks (`function` VARCHAR(32) PRIMARY KEY, sequence BIGINT NOT NULL)", "INSERT INTO camera_assignment_locks VALUES ('ingest',0)",
		`CREATE TABLE node_capabilities (node_id VARCHAR(64), capability VARCHAR(64), capacity INT, PRIMARY KEY (node_id, capability))`,
		"CREATE TABLE assignments (id BIGINT PRIMARY KEY AUTO_INCREMENT, `function` VARCHAR(32) NOT NULL," + `resource_id INT NOT NULL, owner_node_id VARCHAR(64), generation BIGINT NOT NULL, expires_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, holder VARCHAR(64), motion_active BOOLEAN NOT NULL DEFAULT FALSE, transfer_node_id VARCHAR(64), transfer_expires_at BIGINT, UNIQUE KEY (` + "`function`" + `, resource_id)) ENGINE=InnoDB`,
	} {
		execSQL(q)
	}
	root := t.TempDir()
	dir := filepath.Join(root, "7")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	identityDir := t.TempDir()
	for _, d := range []string{root, identityDir} {
		if err := os.Chmod(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	env := recordingNodeEnv(root, filepath.Join(identityDir, "id"))
	env[1] = recordingBindingsEnv + "=7:9"
	c, err := recordingClusterConfig(env)
	if err != nil {
		t.Fatal(err)
	}
	execSQL("INSERT INTO alembic_version VALUES (?)", supportedRevision)
	execSQL(`INSERT INTO cams VALUES(7,9,1,NULL,'synthetic',1,'local',JSON_OBJECT('local',JSON_OBJECT('path',?)))`, dir)
	if !c.preflight(t.Context(), db) {
		t.Fatal("rejected valid policy")
	}
	lease := store.ClusterLease{Function: "ingest", OwnerNodeID: "node", ResourceID: 7, Generation: 1, Holder: "synthetic", ExpiresAt: time.Now().Unix() + 60}
	execSQL("INSERT INTO assignments (`function`,resource_id,owner_node_id,generation,expires_at,updated_at,holder) VALUES ('ingest',7,'node',1,?,1,'synthetic')", lease.ExpiresAt)
	check := func(want bool) {
		t.Helper()
		linked := false
		err := (store.Store{DB: db}).PublishIngestChecked(t.Context(), lease, c.authorize, func() error { linked = true; return nil })
		if linked != want || (err == nil) != want {
			t.Fatalf("publication=%v err=%v", linked, err)
		}
	}
	check(true)
	execSQL("INSERT INTO cams(id,enabled,address) VALUES(8,1,'synthetic')")
	if c.preflight(t.Context(), db) {
		t.Fatal("accepted unbound camera")
	}
	execSQL("DELETE FROM cams WHERE id=8")
	execSQL("UPDATE global_settings SET value='false'")
	check(false)
	execSQL("UPDATE global_settings SET value='true'")
	execSQL("ALTER TABLE users RENAME COLUMN allowrecord TO missing_permission")
	check(false)
	execSQL("ALTER TABLE users RENAME COLUMN missing_permission TO allowrecord")
	for _, change := range []string{"owner=8", "record=0", "record_type='LOCAL'", "enabled=0", "connection_resource_id=1", "address=''", "record_metadata=NULL", "record_metadata=JSON_SET(record_metadata,'$.local.path','/wrong/7')"} {
		execSQL("UPDATE cams SET " + change)
		check(false)
		execSQL(`UPDATE cams SET owner=9,record=1,record_type='local',enabled=1,connection_resource_id=NULL,address='synthetic',record_metadata=JSON_OBJECT('local',JSON_OBJECT('path',?))`, dir)
	}
	execSQL("UPDATE users SET allowrecord=0")
	check(false)
	execSQL("UPDATE users SET allowrecord=1")
	execSQL("UPDATE assignments SET generation=2")
	check(false)
	execSQL("DELETE FROM assignments")
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	media, err := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x72:rate=2", "-t", "62", "-c:v", "libx264", "-threads:v", "1", "-g", "2", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	done := make(chan error, 1)
	go func() { done <- runRecordingCluster(ctx, db, *c, []*os.File{r}) }()
	// Claims require a fresh heartbeat after registration (five seconds).
	if err := w.SetWriteDeadline(time.Now().Add(12 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(media); err != nil {
		t.Fatal(err)
	}
	for {
		files, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 1 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("node exited: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	execSQL("UPDATE users SET allowrecord=0")
	select {
	case err := <-done:
		if err != errRecordingCluster {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop after revocation")
	}
}
