package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -count=1 -run '^TestMediaProcess$' ./cmd/zerohome
// Also set ZEROHOME_TEST_FFMPEG=1 for the real producer and playback checks.
// Additionally set ZEROHOME_TEST_WORKER_KILL=1 for worker-kill (Linux namespaces and pidfd required).
// The checked-in schema subset has no alembic_version. Exercise run's actual
// refusal separately from delivery through the ordinary CLI worker adapter.
func TestMediaProcess(t *testing.T) {
	if mode := os.Getenv("ZH_TEST_MEDIA_CHILD"); mode != "" {
		dir, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", filepath.Join(dir, "s"), "media_fixture"
		if os.Getenv("ZEROHOME_MYSQL_DSN") != cfg.FormatDSN() || (mode != "startup" && mode != "EOF" && mode != "source" && mode != "produce" && mode != "worker" && mode != "worker-kill") {
			t.Fatal("expected private media fixture")
		}
		if mode == "startup" {
			if err := run(); err == nil || err.Error() != "MySQL is unavailable or does not have the expected Alembic revision "+supportedRevision {
				t.Fatalf("expected revision refusal after media readiness, got %v", err)
			}
			return
		}
		mediaHandlerChild(t, mode)
		return
	}
	binary := os.Getenv("ZEROHOME_STORE_TEST_MYSQLD")
	if binary == "" {
		t.Skip("set ZEROHOME_STORE_TEST_MYSQLD to the absolute path of a local MySQL 8 server")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected absolute mysqld path")
	}
	dir := t.TempDir()
	dsn := mediaFixtureDB(t, binary, dir)
	// Keep the namespace-dependent scenario outside the default no-skip gate.
	modes := []string{"startup", "EOF", "source", "produce", "worker"}
	if os.Getenv("ZEROHOME_TEST_WORKER_KILL") == "1" {
		modes = append(modes, "worker-kill")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			abrupt := mode == "worker-kill"
			playback := mode == "produce" || mode == "worker" || abrupt
			if playback && os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
				t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg")
			}
			var worker string
			if mode == "worker" || abrupt {
				worker = filepath.Join(t.TempDir(), "zerohome-media-worker")
				buildCtx, stop := context.WithTimeout(t.Context(), time.Minute)
				defer stop()
				build := exec.CommandContext(buildCtx, "go", "build", "-o", worker, "../zerohome-media-worker")
				build.Env = append(os.Environ(), "GOPROXY=off", "GOMAXPROCS=2")
				if out, err := build.CombinedOutput(); err != nil {
					t.Fatalf("build worker: %v: %s", err, out)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			defer w.Close()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMediaProcess$")
			cmd.Dir = dir
			cmd.Env = []string{"HOST=127.0.0.1", "PORT=0", "ZEROHOME_MEDIA_WORKER=isolated-v1", "ZEROHOME_MEDIA_CAMERA_ID=42",
				"ZEROHOME_MYSQL_DSN=" + dsn, "ZH_TEST_MEDIA_CHILD=" + mode, "GOMAXPROCS=2"}
			if playback {
				cmd.Env = append(cmd.Env, "PATH="+os.Getenv("PATH"), "TMPDIR="+dir)
			}
			cmd.ExtraFiles = []*os.File{r}
			cmd.Stderr = os.Stderr
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				cancel()
				if cmd.ProcessState == nil {
					_ = cmd.Wait()
				}
			}()
			r.Close()
			src := mediaFixtureSource()
			var hub *ingest.Hub
			var stopWorker func()
			if mode == "worker" || abrupt {
				stopWorker = startFixtureWorker(t, ctx, worker, w, src, abrupt)
			} else if mode == "produce" {
				hub = produceMedia(t, ctx, w, src)
			} else {
				writer, err := workerpipe.NewPipeWriter(ctx, w, time.Second, 42, src)
				if err != nil {
					t.Fatal(err)
				}
				for _, rec := range mediaRecords() {
					if err := writer.Write(rec); err != nil {
						t.Fatal(err)
					}
				}
			}
			scan := bufio.NewScanner(out)
			for scan.Scan() {
				if scan.Text() == "reset generation" && mode == "produce" {
					hub.Reset(nil)
				} else if scan.Text() == "terminate worker" && stopWorker != nil {
					stopWorker()
					stopWorker = nil
				} else if scan.Text() == "close worker" && mode == "EOF" {
					w.Close()
				} else {
					t.Log(scan.Text())
				}
			}
			if err := scan.Err(); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Fatal(err)
			}
			if stopWorker != nil {
				t.Fatal("adapter did not request worker termination")
			}
		})
	}
}

func mediaFixtureSource() store.CameraStreamSource {
	return store.CameraStreamSource{Address: "127.0.0.1", Port: 554, Path: "/live", Username: "user", Password: "fixture-only"}
}

func mediaRequest(t *testing.T, ctx context.Context, base, token string) func(string) *http.Response {
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return func(path string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("User-Agent", "fixture-UA")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Header.Get("Cache-Control") != "private, no-store" {
			resp.Body.Close()
			t.Fatal("cacheable media response")
		}
		return resp
	}
}

func checkMediaAuth(t *testing.T, ctx context.Context, base, segment string) {
	t.Helper()
	anonymous := mediaRequest(t, ctx, base, "")
	for _, path := range []string{"/v1/cams/42/stream", "/v1/cams/42/hls/playlist.m3u8", segment} {
		resp := anonymous(path)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("anonymous %s: status=%d", path, resp.StatusCode)
		}
	}
}

// TestMediaLaunch is the socket-smoke.sh --media driver, not a server.
// Only the ordinary server receives the socket DSN. The separately built
// worker writes directly to the server's inherited fd 3.
func TestMediaLaunch(t *testing.T) {
	if os.Getenv("ZH_TEST_MEDIA_LAUNCH") != "1" {
		t.Skip("requires socket-smoke.sh --media and a reviewed migration export")
	}
	dir, err := os.Getwd()
	if err != nil || !strings.HasPrefix(dir, "/tmp/zerohome-socket.") || filepath.Dir(dir) != "/tmp" || os.Geteuid() == 0 {
		t.Fatal("expected private socket smoke directory and ordinary user")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	cmd := exec.CommandContext(ctx, filepath.Join(dir, "zerohome"))
	cmd.Env = []string{"HOST=127.0.0.1", "PORT=0", "ZEROHOME_MEDIA_WORKER=isolated-v1", "ZEROHOME_MEDIA_CAMERA_ID=42",
		"ZEROHOME_MYSQL_DSN=staging_go:staging-only-mysql@unix(" + filepath.Join(dir, "mysql.sock") + ")/staging_go"}
	cmd.ExtraFiles = []*os.File{r}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	logs, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	r.Close()
	stopWorker := startFixtureWorker(t, ctx, filepath.Join(dir, "zerohome-media-worker"), w, mediaFixtureSource(), false)
	scan := bufio.NewScanner(logs)
	var base string
	for scan.Scan() {
		if _, port, ok := strings.Cut(scan.Text(), "zerohome listening on 127.0.0.1:"); ok {
			n, err := strconv.ParseUint(port, 10, 16)
			if err != nil || n == 0 {
				t.Fatal("invalid CLI listener")
			}
			base = fmt.Sprintf("http://127.0.0.1:%d", n)
			break
		}
	}
	if base == "" {
		t.Fatal("ordinary media CLI did not listen")
	}
	request := mediaRequest(t, ctx, base, strings.Repeat("c", 43))
	segment := decodeMedia(t, ctx, request, "/v1/cams/42/stream", "/v1/cams/42/hls/playlist.m3u8")
	checkMediaAuth(t, ctx, base, segment)
	// Keep the worker alive through graceful shutdown; early EOF is fatal.
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	for scan.Scan() {
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	stopWorker()
}

func generateMedia(t *testing.T, ctx context.Context) []byte {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
	cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=30", "-t", "8", "-threads", "1",
		"-c:v", "libx264", "-g", "30", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	cmd.Dir, cmd.Env, cmd.Stderr = os.TempDir(), []string{}, os.Stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// Exec in place as PID 1. Linux tears down every descendant before the
// namespace init can be reaped. The worker hardcodes /tmp and cannot run its
// scratch cleanup on SIGKILL, so give the entire tree a disposable tmpfs.
func TestMediaWorkerInit(t *testing.T) {
	if os.Getenv("ZH_TEST_WORKER_INIT") != "1" {
		t.Skip("worker namespace helper")
	}
	if os.Getpid() != 1 {
		t.Fatal("BLOCKED: not private PID namespace init")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := unix.Unshare(unix.CLONE_NEWNS); err != nil {
		t.Fatalf("BLOCKED: mount namespace: %v", err)
	}
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		t.Fatalf("BLOCKED: private mounts: %v", err)
	}
	if err := unix.Mount("tmpfs", "/tmp", "tmpfs", unix.MS_NODEV|unix.MS_NOSUID|unix.MS_NOEXEC, "size=64m,mode=0700"); err != nil {
		t.Fatalf("BLOCKED: private scratch: %v", err)
	}
	// The build directory may now be hidden by the mount.
	unix.CloseOnExec(6)
	t.Fatal(unix.Exec("/proc/self/fd/6", []string{"zerohome-media-worker"}, []string{"GOMAXPROCS=2"}))
}

// Only the worker holds the bridge writer after Start. Keep its input alive
// through playback so the adapter must fence on worker death, not input EOF.
func startFixtureWorker(t *testing.T, ctx context.Context, binary string, bridge *os.File, src store.CameraStreamSource, abrupt bool) func() {
	t.Helper()
	data := generateMedia(t, ctx)
	pipe := func() (*os.File, *os.File) {
		t.Helper()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close(); w.Close() })
		deadline, _ := ctx.Deadline()
		if err := w.SetWriteDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		return r, w
	}
	media, feed := pipe()
	private, config := pipe()
	var cmd *exec.Cmd
	pidfd := -1
	if abrupt {
		exe, err := os.Open(binary)
		if err != nil {
			t.Fatal(err)
		}
		defer exe.Close()
		cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMediaWorkerInit$")
		cmd.Dir, cmd.Env = "/", []string{"ZH_TEST_WORKER_INIT=1", "GOMAXPROCS=2"}
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		cmd.ExtraFiles = []*os.File{media, private, bridge, exe}
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:                 syscall.CLONE_NEWUSER | syscall.CLONE_NEWPID | syscall.CLONE_NEWNET,
			UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
			GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
			GidMappingsEnableSetgroups: false,
			Pdeathsig:                  syscall.SIGKILL, PidFD: &pidfd,
		}
		cmd.Cancel = func() error { return unix.PidfdSendSignal(pidfd, unix.SIGKILL, nil, 0) }
	} else {
		cmd = exec.CommandContext(ctx, binary)
		cmd.Dir, cmd.Env = os.TempDir(), []string{"GOMAXPROCS=2"}
		cmd.ExtraFiles = []*os.File{media, private, bridge}
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		cmd.WaitDelay = 3 * time.Second
	}
	if err := cmd.Start(); err != nil {
		if abrupt {
			t.Fatalf("BLOCKED: worker namespaces/pidfd: %v", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			feed.Close()
			config.Close()
			_ = cmd.Wait()
		}
		if abrupt {
			unix.Close(pidfd)
			return
		}
		if err := syscall.Kill(-cmd.Process.Pid, 0); !errors.Is(err, syscall.ESRCH) {
			t.Errorf("worker process group remains after Wait: %v", err)
		}
	})
	if abrupt {
		if err := unix.PidfdSendSignal(pidfd, 0, nil, 0); err != nil {
			t.Fatalf("BLOCKED: worker pidfd: %v", err)
		}
	}
	media.Close()
	private.Close()
	bridge.Close()
	descriptor := strings.Join([]string{"ZHSRC1", "42", src.Address, strconv.Itoa(src.Port), src.Path, src.Username, src.Password}, "\x00")
	if _, err := io.WriteString(config, descriptor); err != nil {
		t.Fatal(err)
	}
	config.Close()
	if _, err := feed.Write(data); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if abrupt {
			if err := unix.PidfdSendSignal(pidfd, unix.SIGKILL, nil, 0); err != nil {
				t.Fatalf("BLOCKED: worker pidfd signal: %v", err)
			}
			err := cmd.Wait()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL || ctx.Err() != nil {
				t.Fatalf("expected worker SIGKILL: %v (context: %v)", err, ctx.Err())
			}
		} else {
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("worker termination: %v", err)
			}
		}
		if _, err := feed.Write([]byte{0}); !errors.Is(err, syscall.EPIPE) {
			t.Fatalf("worker input reader leaked: %v", err)
		}
		feed.Close()
	}
}

func produceMedia(t *testing.T, ctx context.Context, w *os.File, src store.CameraStreamSource) *ingest.Hub {
	t.Helper()
	data := generateMedia(t, ctx)
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = workerpipe.Produce(ctx, w, 42, src, hub, gen)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
			if !errors.Is(result, workerpipe.ErrEnded) {
				t.Errorf("producer after reset: %v", result)
			}
		case <-time.After(4 * time.Second):
			t.Error("producer did not exit")
		}
	})
	// Both the fMP4 forwarder and the HLS remuxer need the full burst.
	for hub.Viewers() != 2 {
		select {
		case <-done:
			t.Fatalf("early producer exit: %v", result)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err := hub.Feed(gen, data); err != nil {
		t.Fatal(err)
	}
	return hub
}

func mediaFixtureDB(t *testing.T, binary, dir string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	data, socket := filepath.Join(dir, "data"), filepath.Join(dir, "s")
	args := []string{"--no-defaults", "--persisted-globals-load=OFF", "--skip-networking", "--mysqlx=OFF", "--skip-log-bin", "--skip-name-resolve",
		"--secure-file-priv=NULL", "--local-infile=OFF", "--datadir=" + data, "--tmpdir=" + dir, "--socket=" + socket, "--pid-file=" + filepath.Join(dir, "pid")}
	if os.Geteuid() == 0 {
		args = append(args, "--user=root")
	}
	init := exec.CommandContext(ctx, binary, append(args, "--initialize-insecure")...)
	init.Dir, init.Env = dir, []string{"HOME=" + dir}
	if out, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initialize mysqld: %v\n%s", err, out)
	}
	server := exec.Command(binary, args...)
	server.Dir, server.Env, server.Stderr = dir, init.Env, os.Stderr
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = server.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = server.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			_ = server.Process.Kill()
			<-done
			t.Error("mysqld shutdown timed out")
		}
		if _, err := os.Lstat(socket); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("private MySQL socket remains after shutdown: %v", err)
		}
	})
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for db.PingContext(ctx) != nil {
		select {
		case <-done:
			t.Fatal("mysqld exited during startup")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	var isolated bool
	if err := db.QueryRowContext(ctx, `SELECT @@skip_networking AND @@socket = ? AND @@datadir = ?`, socket, data+"/").Scan(&isolated); err != nil || !isolated {
		t.Fatalf("cannot verify private MySQL: %v", err)
	}
	execSQL := func(stmt string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	execSQL("CREATE DATABASE media_fixture")
	execSQL("USE media_fixture")
	ddl, err := os.ReadFile("../../internal/store/testdata/private_mutations.sql")
	if err != nil {
		t.Fatal(err)
	}
	for stmt := range strings.SplitSeq(string(ddl), ";") {
		if strings.TrimSpace(stmt) != "" {
			execSQL(stmt)
		}
	}
	execSQL(`INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES (7,'A','B','owner@example.test','','user',1,1)`)
	execSQL(`INSERT INTO cams (id,owner,enabled,protocol,address,port,path,username,password,updated_at,added_at) VALUES
		(42,7,1,'rtsp','127.0.0.1',554,'/live','user','fixture-only',1,1),
		(43,7,1,'rtsp','127.0.0.1',554,'/live','user','fixture-only',1,1)`)
	cfg.DBName = "media_fixture"
	return cfg.FormatDSN()
}

func mediaHandlerChild(t *testing.T, mode string) {
	worker, err := mediaWorkerConfig(os.Environ())
	if err != nil {
		t.Fatal(err)
	}
	pipe, err := startMediaWorker(worker)
	if err != nil {
		t.Fatal(err)
	}
	defer pipe.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := pipe.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("mysql", os.Getenv("ZEROHOME_MYSQL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Keep the exact connection-local sessions fixture from internal/store/auth_test.go.
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, `CREATE TEMPORARY TABLE sessions (id INT AUTO_INCREMENT PRIMARY KEY, uid INT NOT NULL, ua VARCHAR(255) NOT NULL,
		ip VARCHAR(255) NOT NULL, last_login BIGINT NOT NULL, last_seen BIGINT NOT NULL,
		added_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, token_hash VARCHAR(64) UNIQUE,
		CHECK (ua <> 'bad UA')) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("c", 43)
	if _, err := db.ExecContext(ctx, `INSERT INTO sessions VALUES (1,7,'fixture-UA','127.0.0.1',1,UNIX_TIMESTAMP(),1,1,SHA2(?,256))`, token); err != nil {
		t.Fatal(err)
	}
	h, err := pipe.newHandler(ctx, "", store.Store{DB: db}, httpapi.AuthConfig{}, httpapi.MediaConfig{})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	const stream = "/v1/cams/42/stream"
	request := mediaRequest(t, ctx, srv.URL, token)
	get := func(path string, want []byte) {
		t.Helper()
		resp := request(path)
		defer resp.Body.Close()
		if want == nil {
			if resp.StatusCode < 400 {
				t.Fatalf("%s: expected refusal, got %d", path, resp.StatusCode)
			}
			return
		}
		limit := len(want) + 1
		if path == stream {
			limit = len(want) // live response remains open after replay
		}
		got, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)))
		if resp.StatusCode != 200 || err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: status=%d bytes=%d error=%v", path, resp.StatusCode, len(got), err)
		}
	}
	const playlist = "/v1/cams/42/hls/playlist.m3u8"
	get("/v1/cams/43/hls/playlist.m3u8", nil)
	var segment string
	if mode == "produce" || mode == "worker" || mode == "worker-kill" {
		segment = decodeMedia(t, ctx, request, stream, playlist)
		checkMediaAuth(t, ctx, srv.URL, segment)
		select {
		case <-pipe.Done():
			t.Fatalf("worker ended during playback: %v", pipe.Err())
		default:
		}
	} else {
		records := mediaRecords()
		get(stream, append(records[0].MP4, records[1].MP4...))
		snap := records[2].Snapshot
		segment = "/v1/cams/42/hls/" + snap.Assets[0].Name
		get(playlist, []byte(snap.Playlist))
		get(segment, snap.Assets[0].TS)
	}
	var live *http.Response
	if mode == "worker-kill" {
		live = request(stream)
		defer live.Body.Close()
		if live.StatusCode != http.StatusOK {
			t.Fatalf("expected live stream before worker loss, got %d", live.StatusCode)
		}
	}
	switch mode {
	case "worker", "worker-kill":
		fmt.Println("terminate worker")
	case "produce":
		fmt.Println("reset generation")
	case "EOF":
		fmt.Println("close worker")
	case "source":
		if _, err := db.ExecContext(ctx, `UPDATE cams SET password='rotated' WHERE id=42`); err != nil {
			t.Fatal(err)
		}
		get(segment, nil)
	}
	select {
	case <-pipe.Done():
	case <-ctx.Done():
		t.Fatal("worker not fenced")
	}
	if mode == "source" {
		if _, err := db.ExecContext(ctx, `UPDATE cams SET password='fixture-only' WHERE id=42`); err != nil {
			t.Fatal(err)
		}
	} else if pipe.Err() == nil {
		t.Fatal("unexpected clean EOF")
	}
	if live != nil {
		// Bytes already on the wire may drain, but the live response must end
		// without waiting for client cancellation. Fresh requests must return
		// only a complete refusal envelope, never cached media or a suffix.
		if _, err := io.Copy(io.Discard, live.Body); err != nil || ctx.Err() != nil {
			t.Fatalf("live stream did not close cleanly: %v (context: %v)", err, ctx.Err())
		}
		for _, path := range []string{playlist, segment, stream} {
			resp := request(path)
			body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
			resp.Body.Close()
			var refusal struct {
				Code string `json:"code"`
			}
			if err != nil || len(body) > 4096 || resp.StatusCode != http.StatusNotFound || json.Unmarshal(body, &refusal) != nil || refusal.Code != "215" {
				t.Fatalf("%s after worker loss: status=%d bytes=%d error=%v", path, resp.StatusCode, len(body), err)
			}
		}
		return
	}
	get(playlist, nil)
	get(segment, nil)
	get(stream, nil)
}

// Decode only bytes returned by authenticated HTTP requests. Freeze the live
// playlist locally so FFmpeg needs neither credentials nor network access.
func decodeMedia(t *testing.T, ctx context.Context, request func(string) *http.Response, stream, playlist string) string {
	t.Helper()
	dir := t.TempDir()
	decode := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-loglevel", "error", "-xerror", "-abort_on", "empty_output",
			"-protocol_whitelist", "file", "-threads", "1", "-i", name, "-map", "0:v:0", "-f", "null", "-")
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("decode %s: %v: %s", name, err, out)
		}
	}
	fetch := func(path string) io.ReadCloser {
		t.Helper()
		resp := request(path)
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			t.Fatalf("%s: status=%d", path, resp.StatusCode)
		}
		return resp.Body
	}
	// The live stream never sends EOF. Stop at the first complete replay GOP.
	body := fetch(stream)
	defer body.Close()
	var split fmp4.Splitter
	buf := make([]byte, 32<<10)
	for {
		n, err := body.Read(buf)
		chunks, splitErr := split.Feed(buf[:n])
		if splitErr != nil {
			t.Fatal(splitErr)
		}
		if len(chunks) != 0 {
			body.Close()
			init, ok := split.Init()
			if !ok {
				t.Fatal("missing fMP4 init")
			}
			decode("stream.mp4", append(init, chunks[0]...))
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(path string, limit int64) []byte {
		t.Helper()
		body := fetch(path)
		defer body.Close()
		data, err := io.ReadAll(io.LimitReader(body, limit+1))
		if err != nil || len(data) == 0 || int64(len(data)) > limit {
			t.Fatalf("%s: bytes=%d error=%v", path, len(data), err)
		}
		return data
	}
	text := string(read(playlist, stagingpipe.MaxPlaylistBytes))
	var segment string
	for line := range strings.Lines(text) {
		name := strings.TrimSpace(line)
		if name == "" || strings.HasPrefix(name, "#") {
			continue
		}
		if filepath.Base(name) != name || !strings.HasSuffix(name, ".ts") {
			t.Fatalf("unexpected segment %q", name)
		}
		segment = "/v1/cams/42/hls/" + name
		if err := os.WriteFile(filepath.Join(dir, name), read(segment, stagingpipe.MaxTSBytes), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if segment == "" {
		t.Fatal("no HLS segments")
	}
	decode("playlist.m3u8", []byte(text+"\n#EXT-X-ENDLIST\n"))
	return segment
}

// Synthetic framing vectors from internal/httpapi/media_worker_linux_test.go.
func mediaRecords() []stagingpipe.Record {
	box := func(kind string, pieces ...[]byte) []byte {
		b := append(make([]byte, 4), kind...)
		for _, p := range pieces {
			b = append(b, p...)
		}
		binary.BigEndian.PutUint32(b, uint32(len(b)))
		return b
	}
	ftyp := box("ftyp", []byte("iso5\x00\x00\x00\x00"))
	movie := box("moov", box("mvhd", make([]byte, 100)),
		box("trak", box("tkhd", make([]byte, 4)), box("mdia", box("mdhd", []byte{0}), box("hdlr", []byte{0}), box("minf", []byte{0}))),
		box("mvex", box("trex", make([]byte, 24))))
	frag := box("moof", box("mfhd", binary.BigEndian.AppendUint32(make([]byte, 4), 1)), box("traf", box("tfhd", []byte{0, 2, 0, 0, 0, 0, 0, 1}),
		box("tfdt", make([]byte, 8)), box("trun", []byte{0, 0, 0, 0, 0, 0, 0, 1})))
	const name = "seg_0_ABCDEFGHIJKLMNOPQRSTUVWXYZ-0.ts"
	ts := make([]byte, 188)
	copy(ts, []byte{0x47, 0x40, 0x30, 0x10})
	return []stagingpipe.Record{
		{Kind: stagingpipe.Init, MP4: append(ftyp, movie...)},
		{Kind: stagingpipe.Fragment, MP4: append(frag, box("mdat", []byte{1, 2, 3})...)},
		{Kind: stagingpipe.HLS, Snapshot: &stagingpipe.Snapshot{
			Playlist: "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:0\n#EXTINF:2.000000,\n" + name + "\n",
			Assets:   []stagingpipe.Asset{{Name: name, TS: ts}},
		}},
	}
}
