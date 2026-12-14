//go:build linux && staging_cluster

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func clusterTestEnv(root string) []string {
	return []string{
		stagingClusterEnableEnv + "=1", stagingClusterScratchEnv + "=" + root, stagingClusterNodeEnv + "=node-a",
		"HOST=127.0.0.1", "PORT=0", "ZEROHOME_APP_VERSION=test-fixture",
		"ZEROHOME_MYSQL_DSN=staging_cli_cluster:Ab12@unix(" + root + "/mysql.sock)/staging_cli_cluster",
		"LC_ALL=C",
	}
}

func TestStagingClusterConfig(t *testing.T) {
	cfg, err := parseStagingClusterConfig(clusterTestEnv("/scratch"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.identity != "/scratch/node-a/identity" || cfg.dataDir != "/scratch/data" || cfg.version != "test-fixture" ||
		cfg.mysql.Net != "unix" || cfg.mysql.Addr != "/scratch/mysql.sock" || cfg.mysql.Timeout <= 0 ||
		cfg.mysql.ReadTimeout <= 0 || cfg.mysql.WriteTimeout <= 0 {
		t.Fatal("unexpected derived staging configuration")
	}
	for _, tc := range []struct{ name, entry, reason string }{
		{"partial", stagingClusterEnableEnv + "=", "explicit activation"},
		{"missing scratch", stagingClusterScratchEnv + "=", "explicit activation"},
		{"invalid slot", stagingClusterNodeEnv + "=node-c", "node-a or node-b"},
		{"nonloopback", "HOST=0.0.0.0", "HOST=127.0.0.1 and PORT=0"},
		{"port", "PORT=8000", "HOST=127.0.0.1 and PORT=0"},
		{"root", stagingClusterScratchEnv + "=/", "scratch path"},
		{"relative", stagingClusterScratchEnv + "=scratch", "scratch path"},
		{"unclean", stagingClusterScratchEnv + "=/scratch/../root", "scratch path"},
		{"control", stagingClusterScratchEnv + "=/scr\tatch", "scratch path"},
		{"long", stagingClusterScratchEnv + "=/" + strings.Repeat("a", 108), "scratch path"},
		{"dsn tcp", "ZEROHOME_MYSQL_DSN=staging_cli_cluster:Ab12@tcp(localhost)/staging_cli_cluster", "scratch Unix socket"},
		{"dsn foreign", "ZEROHOME_MYSQL_DSN=staging_cli_cluster:Ab12@unix(/scratch/mysql.sock)/foreign", "scratch Unix socket"},
		{"dsn options", "ZEROHOME_MYSQL_DSN=staging_cli_cluster:Ab12@unix(/scratch/mysql.sock)/staging_cli_cluster?timeout=1s", "scratch Unix socket"},
		{"dsn empty options", "ZEROHOME_MYSQL_DSN=staging_cli_cluster:Ab12@unix(/scratch/mysql.sock)/staging_cli_cluster?", "scratch Unix socket"},
		{"dsn nonhex", "ZEROHOME_MYSQL_DSN=staging_cli_cluster:do-not-log-me@unix(/scratch/mysql.sock)/staging_cli_cluster", "hex password"},
		{"media", stagingCLIEnableEnv + "=", "conflicts with CLI media staging"},
		{"other media", stagingCLICameraEnv + "=", "conflicts with CLI media staging"},
		{"unrelated", "ZEROHOME_ENABLE_ICE_CONFIG=", "unexpected ZEROHOME_"},
		{"typo", stagingClusterEnableEnv + "_TYPO=", "unexpected ZEROHOME_"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := clusterTestEnv("/scratch")
			key, _, _ := strings.Cut(tc.entry, "=")
			found := false
			for i, entry := range env {
				if strings.HasPrefix(entry, key+"=") {
					env[i], found = tc.entry, true
				}
			}
			if !found {
				env = append(env, tc.entry)
			}
			if _, err := parseStagingClusterConfig(env); err == nil || !strings.Contains(err.Error(), tc.reason) ||
				strings.Contains(err.Error(), "do-not-log-me") {
				t.Fatalf("expected sanitized %q error, got %v", tc.reason, err)
			}
		})
	}
}

func TestStagingClusterDispatch(t *testing.T) {
	// Use a normal-startup configuration error to verify dispatch without
	// binding or needing a DB in either case.
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "ZEROHOME_") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Run("absent", func(t *testing.T) {
		t.Setenv(recordingRootEnv, "relative-path")
		if err := run(); err == nil || !strings.Contains(err.Error(), recordingRootEnv) {
			t.Fatalf("expected ordinary startup without opt-in, got %v", err)
		}
	})
	t.Setenv(stagingClusterEnableEnv, "")
	if err := run(); err == nil || !strings.Contains(err.Error(), "explicit activation") {
		t.Fatalf("expected cluster configuration error, got %v", err)
	}
}

func TestStagingClusterScratchAndSlot(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg, err := parseStagingClusterConfig(clusterTestEnv(root))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{cfg.dataDir, filepath.Dir(cfg.identity)} {
		if err := os.Mkdir(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	socket, err := net.Listen("unix", cfg.socket)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	uid := uint32(os.Geteuid())
	slot, err := openStagingClusterSlot(cfg, uid)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(slot)
	if _, err := openStagingClusterSlot(cfg, uid+1); err == nil {
		t.Fatal("accepted foreign owner")
	}
	if err := os.Chmod(cfg.dataDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := openStagingClusterSlot(cfg, uid); err == nil {
		t.Fatal("accepted non-private datadir")
	}
	if err := os.Chmod(cfg.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	linked := *cfg
	linked.scratch = alias
	if _, err := openStagingClusterSlot(&linked, uid); err == nil {
		t.Fatal("accepted symlink in scratch path")
	}
	for _, addIdentity := range []func() error{
		func() error { return os.WriteFile(cfg.identity, []byte("existing"), 0o600) },
		func() error { return os.Symlink("missing", cfg.identity) },
	} {
		if err := addIdentity(); err != nil {
			t.Fatal(err)
		}
		if err := claimStagingClusterSlot(slot); err == nil || !strings.Contains(err.Error(), "identity already exists") {
			t.Fatalf("expected identity collision, got %v", err)
		}
		if _, err := os.Lstat(filepath.Join(root, "node-a", "started")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("identity collision created a claim marker: %v", err)
		}
		if err := os.Remove(cfg.identity); err != nil {
			t.Fatal(err)
		}
	}
	if err := claimStagingClusterSlot(slot); err != nil {
		t.Fatal(err)
	}
	if err := claimStagingClusterSlot(slot); err == nil || !strings.Contains(err.Error(), "slot already claimed") {
		t.Fatalf("expected slot collision, got %v", err)
	}
	if info, err := os.Stat(filepath.Join(root, "node-a", "started")); err != nil || info.Mode() != 0o600 {
		t.Fatalf("expected retained 0600 marker: %v, %v", info, err)
	}
}

func TestStagingClusterHTTPAllowlist(t *testing.T) {
	h, err := newStagingClusterHandler("fixture-marker")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/v1/health", 200}, {"GET", "/v1/version", 200},
		{"HEAD", "/v1/health", 405}, {"OPTIONS", "/v1/version", 405},
		{"GET", "/v1/cluster", 404}, {"GET", "/v1/users", 404},
		{"GET", "/v1/openapi.json", 404}, {"GET", "/v1/cursedapi.md", 404},
		{"GET", "/v1/health/", 404}, {"GET", "/v1/%68ealth", 404},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, w.Code, tc.status)
		}
		if tc.path == "/v1/version" && tc.status == 200 && !strings.Contains(w.Body.String(), "fixture-marker") {
			t.Error("version did not include fixture marker")
		}
	}
}

func TestStagingClusterFDAudit(t *testing.T) {
	if os.Getenv("CLI_CLUSTER_FD_TEST_CHILD") == "1" {
		if err := auditStagingClusterFDs(); err != nil {
			_, _ = io.WriteString(os.Stderr, err.Error())
			os.Exit(1)
		}
		if err := reportStagingClusterReady(1, "127.0.0.1:12345"); err != nil {
			_, _ = io.WriteString(os.Stderr, err.Error())
			os.Exit(1)
		}
		os.Exit(0)
	}
	devNull, err := os.Open("/dev/null")
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	for _, tc := range []struct{ name, reason string }{
		{"valid", ""}, {"extra fd", "fd 3 and above"}, {"wrong stdin", "read-only /dev/null"},
		{"stdout file", "anonymous write-only readiness pipe"}, {"stderr alias", "separate anonymous"},
		{"broken pipe", "could not report readiness"}, {"full pipe", "could not report readiness"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStagingClusterFDAudit$")
			cmd.Env = []string{"CLI_CLUSTER_FD_TEST_CHILD=1", "GORACE=atexit_sleep_ms=0"}
			cmd.Stdin = devNull
			read, write, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer read.Close()
			defer write.Close()
			cmd.Stdout = write
			var diagnostics strings.Builder
			cmd.Stderr = &diagnostics
			switch tc.name {
			case "extra fd":
				cmd.ExtraFiles = []*os.File{devNull}
			case "wrong stdin":
				cmd.Stdin = strings.NewReader("input")
			case "stdout file":
				f, err := os.CreateTemp(t.TempDir(), "stdout")
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				cmd.Stdout = f
			case "stderr alias":
				cmd.Stderr = write
			case "broken pipe":
				read.Close()
			case "full pipe":
				fd := int(write.Fd())
				if err := unix.SetNonblock(fd, true); err != nil {
					t.Fatal(err)
				}
				for {
					_, err := unix.Write(fd, make([]byte, 4096))
					if err == unix.EAGAIN {
						break
					}
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			err = cmd.Run()
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("valid descriptors refused: %v: %s", err, diagnostics.String())
				}
				write.Close()
				if record, err := io.ReadAll(read); err != nil || string(record) != "READY 127.0.0.1:12345\n" {
					t.Fatalf("unexpected readiness record %q: %v", record, err)
				}
				return
			}
			if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 1 ||
				(tc.name != "stderr alias" && !strings.Contains(diagnostics.String(), tc.reason)) {
				t.Fatalf("expected audited child failure (%s), got %v: %s", tc.reason, err, diagnostics.String())
			}
			if tc.name == "stderr alias" {
				write.Close()
				if body, err := io.ReadAll(read); err != nil || !strings.Contains(string(body), tc.reason) {
					t.Fatalf("missing alias rejection: %q, %v", body, err)
				}
			}
		})
	}
}

func TestStagingClusterShutdownCancellation(t *testing.T) {
	cleanup := errors.New("cleanup failed")
	for _, tc := range []struct {
		name     string
		signaled bool
		result   error
		wantErr  bool
	}{
		{"signal", true, context.Canceled, false},
		{"startup cancellation", false, context.Canceled, true},
		{"joined error", true, errors.Join(context.Canceled, cleanup), true},
		{"unexpected nil", true, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { <-ctx.Done(); done <- tc.result }()
			p := stagingClusterProcesses{cancelCoordinator: cancel, coordinatorDone: done, signaled: tc.signaled}
			if err := p.shutdown(); (err != nil) != tc.wantErr || (errors.Is(tc.result, cleanup) && !errors.Is(err, cleanup)) {
				t.Fatalf("unexpected shutdown result: %v", err)
			}
			if p.coordinatorDone != nil {
				t.Fatal("coordinator was not joined")
			}
		})
	}
}
