package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

const multiMode = "ZEROHOME_MEDIA_WORKER=isolated-multi-v1"
const multiList = "ZEROHOME_MEDIA_ALLOWLIST=43:7,42:7"

func TestMultiMediaConfig(t *testing.T) {
	env := []string{multiMode, multiList, workerEnv[2]}
	cfg, err := mediaWorkerConfig(env)
	if err != nil || cfg == nil || len(cfg.cameras) != 2 || cfg.cameras[0].CameraID != 43 || cfg.cameras[1].OwnerID != 7 {
		t.Fatal("bad operator order")
	}
	for _, extra := range []string{"ZEROHOME_MEDIA_CAMERA_ID=", "ZEROHOME_MEDIA_EXEC=never-echo", "ZEROHOME_CLUSTER_ENABLED=0", "ZEROHOME_TELEGRAM_NOTIFICATIONS=1", "ZEROHOME_STAGING_CLI_MEDIA=", "ZEROHOME_TRUST_PROXY_REAL_IP=1", "HOST=localhost", "PORT=http", "ZEROHOME_UNKNOWN=1"} {
		if _, err := mediaWorkerConfig(append(env, extra)); err == nil || strings.Contains(err.Error(), "never-echo") {
			t.Fatal("unexpected configuration result")
		}
	}
	for _, bad := range [][]string{env[:2], env[1:], {multiMode, workerEnv[2]}, append(workerEnv, multiList), {multiMode, multiList, "ZEROHOME_MYSQL_DSN=root@tcp(127.0.0.1)/db"}, {multiMode, "ZEROHOME_MEDIA_ALLOWLIST=42:7,42:8", workerEnv[2]}} {
		if _, err := mediaWorkerConfig(bad); err == nil {
			t.Fatal("accepted incomplete or conflicting media config")
		}
	}
}

func TestMultiMediaDescriptors(t *testing.T) {
	if os.Getenv("ZH_TEST_MEDIA_MULTI_FD") == "truncated" {
		if err := run(); err == nil || err.Error() != "CLI media did not become ready" {
			t.Fatalf("expected startup refusal before database: %v", err)
		}
		for _, fd := range []uintptr{3, 4} {
			if _, err := unix.FcntlInt(fd, unix.F_GETFD, 0); err != unix.EBADF {
				t.Fatal("startup error left a reader open")
			}
		}
		return
	}
	if os.Getenv("ZH_TEST_MEDIA_MULTI_FD") != "" {
		if err := run(); err == nil || !strings.Contains(err.Error(), "distinct inherited anonymous") {
			t.Fatalf("unexpected result: %v", err)
		}
		if flags, err := unix.FcntlInt(3, unix.F_GETFD, 0); err != nil || flags != 0 {
			t.Fatal("first descriptor adopted before complete audit")
		}
		return
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	r2, w2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	defer w2.Close()
	// Keep the first pipe silent. A bad second header must fail the whole
	// startup promptly rather than waiting out the first pipe's timeout.
	bad, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	if _, err := writer.Write([]byte("ZHMEDIA1")); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	for name, files := range map[string][]*os.File{"truncated": {r, bad}, "alias": {r, r}, "extra": {r, r2, w}, "missing": {r}, "stdio": {r, r2}, "write": {r, w2}} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMultiMediaDescriptors$")
			cmd.Env = []string{multiMode, multiList, workerEnv[2], "ZH_TEST_MEDIA_MULTI_FD=" + name, "GOMAXPROCS=2"}
			cmd.ExtraFiles = files
			if name == "stdio" {
				cmd.Stdin = w2
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
		})
	}
}

// Exercise run itself, including revision and listener gates, on a private
// synthetic schema. The revision marker is not a migration/parity test.
func TestMultiMediaProcess(t *testing.T) {
	if mode := os.Getenv("ZH_TEST_MEDIA_MULTI_CHILD"); mode != "" {
		dir, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", filepath.Join(dir, "s"), "media_fixture"
		if os.Getenv("ZEROHOME_MYSQL_DSN") != cfg.FormatDSN() {
			t.Fatal("expected private socket")
		}
		log.SetOutput(os.Stdout)
		log.SetFlags(0)
		err = run()
		switch mode {
		case "owner", "header":
			if err != store.ErrStandaloneSource {
				t.Fatalf("expected source refusal: %v", err)
			}
		case "revoke", "transfer":
			if err == nil || err.Error() != "media worker pipe stopped unexpectedly" {
				t.Fatalf("unexpected terminal error: %v", err)
			}
		case "shutdown":
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("unexpected mode")
		}
		return
	}
	binary := os.Getenv("ZEROHOME_STORE_TEST_MYSQLD")
	if binary == "" {
		t.Skip("requires private MySQL 8")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected absolute mysqld path")
	}
	dir := t.TempDir()
	dsn := mediaFixtureDB(t, binary, dir)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	token := strings.Repeat("c", 43)
	for _, stmt := range []string{"CREATE TABLE alembic_version(version_num VARCHAR(64))", "INSERT INTO alembic_version VALUES ('" + supportedRevision + "')", "INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','false')", `CREATE TABLE sessions (id INT AUTO_INCREMENT PRIMARY KEY, uid INT NOT NULL, ua VARCHAR(255) NOT NULL, ip VARCHAR(255) NOT NULL, last_login BIGINT NOT NULL, last_seen BIGINT NOT NULL, added_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, token_hash VARCHAR(64) UNIQUE)`, "INSERT INTO sessions VALUES (1,7,'fixture-UA','127.0.0.1',1,UNIX_TIMESTAMP(),1,1,SHA2('" + token + "',256))"} {
		if _, err := db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(t.Context(), `INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES (8,'C','D','second@example.test','','user',1,1)`); err != nil {
		t.Fatal(err)
	}
	repo := store.Store{DB: db}
	binding := store.StandaloneCamera{CameraID: 43, OwnerID: 7}
	viewer := store.Principal{UserID: 8, Role: "user"}
	if _, err := repo.ReadStandaloneSource(t.Context(), viewer, binding); err != store.ErrCameraNotFound {
		t.Fatal("operator grant overrode viewer visibility")
	}
	viewer.Role = "admin"
	if src, err := repo.ReadStandaloneSource(t.Context(), viewer, binding); err != nil || src != mediaFixtureSource() {
		t.Fatal("authorized admin denied")
	}
	binding.OwnerID = 8
	if _, err := repo.ReadStandaloneSource(t.Context(), viewer, binding); err != store.ErrCameraNotFound {
		t.Fatal("admin visibility overrode operator grant")
	}
	for _, mode := range []string{"owner", "header", "shutdown", "transfer", "revoke"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMultiMediaProcess$")
			cmd.Dir = dir
			list := multiList
			if mode == "owner" {
				list = "ZEROHOME_MEDIA_ALLOWLIST=43:7,42:8"
			}
			cmd.Env = []string{multiMode, list, "ZEROHOME_MYSQL_DSN=" + dsn, "HOST=127.0.0.1", "PORT=0", "ZH_TEST_MEDIA_MULTI_CHILD=" + mode, "GOMAXPROCS=2"}
			cmd.Stderr = os.Stderr
			writers := make(map[int64]*os.File)
			for _, id := range []int64{43, 42} {
				r, w, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				defer r.Close()
				defer w.Close()
				writers[id] = w
				cmd.ExtraFiles = append(cmd.ExtraFiles, r)
				src := mediaFixtureSource()
				if mode == "header" && id == 42 {
					src.Path = "/wrong"
				}
				writer, err := workerpipe.NewPipeWriter(ctx, w, time.Second, id, src)
				if err != nil {
					t.Fatal(err)
				}
				records := mediaRecords()
				records[1].MP4[len(records[1].MP4)-1] = byte(id)
				records[2].Snapshot.Assets[0].TS[187] = byte(id)
				for _, rec := range records {
					if err := writer.Write(rec); err != nil {
						t.Fatal(err)
					}
				}
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if cmd.ProcessState == nil {
					cancel()
					_ = cmd.Wait()
				}
			}()
			for _, r := range cmd.ExtraFiles {
				r.Close()
			}
			scan := bufio.NewScanner(out)
			if !scan.Scan() {
				t.Fatal("missing child result")
			}
			if mode == "owner" || mode == "header" {
				if scan.Text() != "PASS" {
					t.Fatalf("unexpected startup: %s", scan.Text())
				}
			} else {
				addr, ok := strings.CutPrefix(scan.Text(), "zerohome listening on ")
				if !ok || !strings.HasPrefix(addr, "127.0.0.1:") {
					t.Fatalf("bad listener: %s", scan.Text())
				}
				request := mediaRequest(t, ctx, "http://"+addr, token)
				asset := mediaRecords()[2].Snapshot.Assets[0]
				check := func(id int, active bool) bool {
					resp := request(fmt.Sprintf("/v1/cams/%d/hls/%s", id, asset.Name))
					defer resp.Body.Close()
					body, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
					if err != nil {
						t.Fatal(err)
					}
					if !active {
						return resp.StatusCode == 404
					}
					asset.TS[187] = byte(id)
					if resp.StatusCode != 200 || !bytes.Equal(body, asset.TS) {
						t.Fatalf("camera %d: %d bytes, status %d", id, len(body), resp.StatusCode)
					}
					return true
				}
				check(42, true)
				check(43, true)
				if mode == "transfer" {
					live := request("/v1/cams/43/stream")
					defer live.Body.Close()
					recs := mediaRecords()
					want := append(recs[0].MP4, recs[1].MP4...)
					want[len(want)-1] = 43
					got := make([]byte, len(want))
					if _, err := io.ReadFull(live.Body, got); err != nil || !bytes.Equal(got, want) {
						t.Fatal("wrong fMP4 replay")
					}
					if _, err := db.ExecContext(ctx, "UPDATE cams SET owner=8 WHERE id=43"); err != nil {
						t.Fatal(err)
					}
					// With no new requests the monitor must fence the existing viewer
					// and release the producer, without disturbing the other pipe.
					if n, err := io.Copy(io.Discard, live.Body); n != 0 || err != nil || ctx.Err() != nil {
						t.Fatalf("stream not cleanly fenced: %d bytes, %v", n, err)
					}
					fds := []unix.PollFd{{Fd: int32(writers[43].Fd())}}
					if _, err := unix.Poll(fds, 1000); err != nil || fds[0].Revents&unix.POLLERR == 0 {
						t.Fatal("producer still connected")
					}
					if _, err := db.ExecContext(ctx, "UPDATE cams SET owner=7 WHERE id=43"); err != nil {
						t.Fatal(err)
					}
					if !check(43, false) {
						t.Fatal("restoring ownership revived revoked media")
					}
					check(42, true)
					writers[42].Close()
				} else if mode == "shutdown" {
					checkMediaAuth(t, ctx, "http://"+addr, "/v1/cams/42/hls/"+asset.Name)
					if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
						t.Fatal(err)
					}
				} else {
					writers[43].Close()
					for !check(43, false) {
						time.Sleep(20 * time.Millisecond)
					}
					check(42, true)
					// No viewer requests after rotation: periodic revalidation must stop the last pipe.
					if _, err := db.ExecContext(ctx, "UPDATE cams SET path='/rotated' WHERE id=42"); err != nil {
						t.Fatal(err)
					}
				}
			}
			for scan.Scan() {
				t.Log(scan.Text())
			}
			if err := cmd.Wait(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
