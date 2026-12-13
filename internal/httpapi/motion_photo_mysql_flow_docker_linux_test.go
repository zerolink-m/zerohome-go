package httpapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// The fixture only uses local images, a private Docker network, a tmpfs data
// directory, and a Unix socket. It never uses an external DSN or publishes a port.
func startMotionPhotoFlowMySQL(t *testing.T) *sql.DB {
	t.Helper()
	const (
		mysqlTag = "mysql:8.4.8"
		appTag   = "ghcr.io/zerolink-m/zerohome:stable"
		// Keep these in sync with scripts/session-parity/run.sh.
		appRevision = "2d9667fa5862e34a8cf7240a017bc40a61cc5a61"
		schemaHead  = "49100_device_activity"
		database    = "motion_photo_flow"
		user        = "motion_photo_flow"
	)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	docker := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v\n%s", args[0], err, out)
		}
		return strings.TrimSpace(string(out))
	}
	cleanup := func(args ...string) {
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
				t.Errorf("docker cleanup %v: %v\n%s", args, err, out)
			}
		})
	}
	appInfo := strings.Fields(docker("image", "inspect", "--format", `{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}}`, appTag))
	if len(appInfo) != 2 || appInfo[1] != appRevision {
		t.Fatalf("%s is not at pinned migration revision %s: %v", appTag, appRevision, appInfo)
	}
	mysqlImage := docker("image", "inspect", "--format", "{{.Id}}", mysqlTag)

	// Keep the socket pathname well below Linux's sockaddr_un limit. The
	// private outer directory isn't mounted or chowned by the container.
	dir, err := os.MkdirTemp("/tmp", "zh-motion-photo-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("remove MySQL socket directory: %v", err)
		}
	})
	socketDir := filepath.Join(dir, "socket")
	if err := os.Mkdir(socketDir, 0700); err != nil {
		t.Fatal(err)
	}
	// The entrypoint chowns the mount to mysql. Keep it removable by an
	// unprivileged test runner even if a forced stop leaves a socket or lock.
	// The outer directory remains private (0700).
	if err := os.Chmod(socketDir, 0777); err != nil {
		t.Fatal(err)
	}
	network := docker("network", "create", "--internal", "zh-motion-photo-"+strings.ToLower(rand.Text()))
	cleanup("network", "rm", network)

	password := rand.Text()
	dbContainer := docker("create", "--network", network, "--network-alias", "mysql",
		"--tmpfs", "/var/lib/mysql:rw,size=512m",
		"--mount", "type=bind,src="+socketDir+",dst=/test-socket",
		"--env", "MYSQL_ROOT_PASSWORD="+rand.Text(), "--env", "MYSQL_INITDB_SKIP_TZINFO=1",
		"--env", "MYSQL_DATABASE="+database, "--env", "MYSQL_USER="+user, "--env", "MYSQL_PASSWORD="+password,
		mysqlImage, "--socket=/test-socket/mysql.sock")
	cleanup("rm", "-fv", dbContainer)
	docker("start", dbContainer)

	// TCP readiness inside the container excludes the bootstrap server, which
	// uses --skip-networking; the Go pool itself only uses the host-side socket.
	readyCtx, stopWaiting := context.WithTimeout(ctx, 90*time.Second)
	defer stopWaiting()
	for {
		out, err := exec.CommandContext(readyCtx, "docker", "exec", "--env", "MYSQL_PWD="+password, dbContainer,
			"mysql", "--host=127.0.0.1", "--connect-timeout=2", "--user="+user,
			"--batch", "--skip-column-names", "--execute=SELECT VERSION()", database).CombinedOutput()
		if err == nil {
			if version := strings.TrimSpace(string(out)); version != "8.4.8" {
				t.Fatalf("MySQL version = %q, want 8.4.8", version)
			}
			break
		}
		if readyCtx.Err() != nil || docker("inspect", "--format", "{{.State.Running}}", dbContainer) != "true" {
			t.Fatalf("MySQL not ready: %v\n%s\n%s", err, out, docker("logs", "--tail", "30", dbContainer))
		}
		time.Sleep(250 * time.Millisecond)
	}

	migrator := docker("create", "--network", network, "--no-healthcheck",
		"--env", "DB_HOST=mysql", "--env", "DB_NAME="+database, "--env", "DB_USER="+user,
		"--env", "DB_PASSWORD="+password, appInfo[0], "alembic", "upgrade", "head")
	cleanup("rm", "-fv", migrator)
	docker("start", "-a", migrator)
	if code := docker("inspect", "--format", "{{.State.ExitCode}}", migrator); code != "0" {
		t.Fatalf("pinned migration exited %s:\n%s", code, docker("logs", "--tail", "30", migrator))
	}

	cfg := mysql.NewConfig()
	cfg.User, cfg.Passwd = user, password
	cfg.Net, cfg.Addr, cfg.DBName = "unix", filepath.Join(socketDir, "mysql.sock"), database
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close MySQL pool: %v", err)
		}
	})
	var head string
	if err := db.QueryRowContext(ctx, "SELECT version_num FROM alembic_version").Scan(&head); err != nil || head != schemaHead {
		t.Fatalf("Alembic head = %q, want %q (err=%v)", head, schemaHead, err)
	}
	t.Logf("MySQL 8.4.8 with pinned Alembic head %s", head)
	return db
}
