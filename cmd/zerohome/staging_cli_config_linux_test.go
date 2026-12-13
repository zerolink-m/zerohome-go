//go:build linux && staging_media

package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStagingCLIStaticGuards(t *testing.T) {
	const scratch = "/tmp/private-cli-test"
	const dsn = "staging_cli_media:dummy-test-password@unix(" + scratch + "/mysql.sock)/staging_cli_media"
	for _, key := range []string{recordingRootEnv, switchDeleteEnv, "ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE", "ZEROHOME_ALLOW_QUIESCENT_USER_DELETE", "ZEROHOME_TRUST_PROXY_REAL_IP", "ZEROHOME_ENABLE_ICE_CONFIG", "ZEROHOME_LEGACY_SESSION_SECRET", "ZEROHOME_LEGACY_SESSION_ALGORITHM"} {
		t.Setenv(key, "")
	}
	const host, port, id = "127.0.0.1", "0", "42"
	cfg, err := validateStagingCLIConfig(host, port, dsn, id, scratch)
	if err != nil || cfg.cameraID != 42 || cfg.socket != scratch+"/mysql.sock" || cfg.dataDir != scratch+"/data" {
		t.Fatalf("valid config rejected: cfg=%+v err=%v", cfg, err)
	}
	for _, tc := range []struct{ name, host, port, dsn, id, scratch string }{
		{"wildcard", "0.0.0.0", port, dsn, id, scratch},
		{"implicit host", "", port, dsn, id, scratch},
		{"hostname", "localhost", port, dsn, id, scratch},
		{"ipv6", "::1", port, dsn, id, scratch},
		{"fixed port", host, "8000", dsn, id, scratch},
		{"tcp", host, port, "staging_cli_media:dummy-test-password@tcp(127.0.0.1:3306)/staging_cli_media", id, scratch},
		{"system socket", host, port, strings.Replace(dsn, scratch, "/run/mysqld", 1), id, scratch},
		{"other schema", host, port, dsn + "_production", id, scratch},
		{"admin user", host, port, strings.Replace(dsn, "staging_cli_media:", "root:", 1), id, scratch},
		{"dsn flags", host, port, dsn + "?allowAllFiles=true", id, scratch},
		{"dsn absent", host, port, "", id, scratch},
		{"negative id", host, port, dsn, "-1", scratch},
		{"zero id", host, port, dsn, "0", scratch},
		{"out of range id", host, port, dsn, "9223372036854775808", scratch},
		{"relative scratch", host, port, dsn, id, "scratch"},
		{"unclean scratch", host, port, dsn, id, scratch + "/../private-cli-test"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := validateStagingCLIConfig(tc.host, tc.port, tc.dsn, tc.id, tc.scratch)
			if cfg != nil || err == nil || strings.Contains(err.Error(), "dummy-test-password") {
				t.Fatalf("expected sanitized configuration rejection, got cfg=%+v err=%v", cfg, err)
			}
		})
	}
	for _, key := range []string{recordingRootEnv, switchDeleteEnv, "ZEROHOME_ENABLE_ICE_CONFIG", "ZEROHOME_LEGACY_SESSION_SECRET"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "1")
			if cfg, err := validateStagingCLIConfig(host, port, dsn, id, scratch); cfg != nil || err == nil {
				t.Fatalf("expected incompatible opt-in rejection, got cfg=%+v err=%v", cfg, err)
			}
		})
	}
}

func TestStagingCLIScratchGuards(t *testing.T) {
	scratch, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := &stagingCLIConfig{cameraID: 1, socket: filepath.Join(scratch, "mysql.sock"), dataDir: filepath.Join(scratch, "data")}
	if err := os.Chmod(scratch, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(cfg.dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	uid := uint32(os.Geteuid())
	if err := checkStagingCLIScratchOwner(cfg, uid); err == nil {
		t.Fatal("accepted missing socket")
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: cfg.socket, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := checkStagingCLIScratchOwner(cfg, uid); err != nil {
		t.Fatal(err)
	}
	if err := checkStagingCLIScratchOwner(cfg, uid+1); err == nil {
		t.Fatal("accepted foreign owner")
	}
	alias := filepath.Join(scratch, "alias")
	if err := os.Symlink(scratch, alias); err != nil {
		t.Fatal(err)
	}
	if err := checkStagingCLIScratchOwner(&stagingCLIConfig{socket: filepath.Join(alias, "mysql.sock"), dataDir: filepath.Join(alias, "data")}, uid); err == nil {
		t.Fatal("accepted aliased scratch directory")
	}
	if err := os.Chmod(scratch, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := checkStagingCLIScratchOwner(cfg, uid); err == nil {
		t.Fatal("accepted non-private scratch directory")
	}
}

func TestStagingCLIAdoptsOnlyExpectedDescriptorsBeforeDB(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	defer write.Close()
	device, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer device.Close()
	adopted := "requires a canonical scratch directory"
	if os.Geteuid() == 0 {
		adopted = "must run unprivileged"
	}
	const rejected = "could not adopt the inherited read pipe"
	for _, tc := range []struct {
		name, reason string
		fds          []*os.File
	}{
		{"missing", rejected, nil},
		{"write end", rejected, []*os.File{write}},
		{"not a pipe", rejected, []*os.File{device}},
		{"extra", rejected, []*os.File{read, device}},
		{"read end", adopted, []*os.File{read}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStagingCLIHelper$")
			cmd.ExtraFiles = tc.fds
			cmd.Env = []string{
				"ZEROHOME_TEST_STAGING_CLI_HELPER=run",
				stagingCLIEnableEnv + "=1", stagingCLICameraEnv + "=42", stagingCLIScratchEnv + "=/nonexistent-scratch",
				"HOST=127.0.0.1", "PORT=0",
				"ZEROHOME_MYSQL_DSN=staging_cli_media:dummy-test-password@unix(/nonexistent-scratch/mysql.sock)/staging_cli_media",
			}
			output, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(output), tc.reason) || strings.Contains(string(output), "READY ") {
				t.Fatalf("expected %q before DB or listener, got %v: %s", tc.reason, err, output)
			}
		})
	}
}

func TestStagingCLIReportsReadinessOnPrivatePipe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStagingCLIHelper$")
	cmd.Env = []string{"ZEROHOME_TEST_STAGING_CLI_HELPER=ready"}
	if output, err := cmd.Output(); err != nil || string(output) != "READY 127.0.0.1:12345\n" {
		t.Fatalf("unexpected readiness record: %q, err=%v", output, err)
	}
}

func TestStagingCLIHelper(t *testing.T) {
	switch os.Getenv("ZEROHOME_TEST_STAGING_CLI_HELPER") {
	case "run":
		main()
		os.Exit(0)
	case "ready":
		if err := reportStagingCLIReady("127.0.0.1:12345"); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
}
