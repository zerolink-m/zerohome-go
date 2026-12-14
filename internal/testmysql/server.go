// Package testmysql starts disposable, Unix-socket-only MySQL test servers.
package testmysql

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

type Server struct {
	Admin *sql.DB
	Open  func(*testing.T, string) *sql.DB
	DSN   string
}

func Start(t *testing.T) Server {
	t.Helper()
	binary := os.Getenv("ZEROHOME_STORE_TEST_MYSQLD")
	if binary == "" {
		t.Skip("set ZEROHOME_STORE_TEST_MYSQLD to the absolute path of a local MySQL 8 server")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("expected an absolute mysqld path")
	}
	dir := t.TempDir()
	socket := filepath.Join(dir, "s")
	args := []string{"--no-defaults", "--skip-networking", "--mysqlx=OFF", "--skip-log-bin", "--secure-file-priv=NULL",
		"--datadir=" + filepath.Join(dir, "data"), "--tmpdir=" + dir, "--socket=" + socket, "--pid-file=" + filepath.Join(dir, "mysql.pid")}
	if os.Geteuid() == 0 {
		args = append(args, "--user=root")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	init := exec.CommandContext(ctx, binary, append(args, "--initialize-insecure")...)
	init.Dir = dir
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initialize mysqld: %v\n%s", err, output)
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Stderr = dir, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
			if exitErr != nil {
				t.Errorf("mysqld: %v", exitErr)
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("mysqld shutdown timed out")
		}
	})
	open := func(t *testing.T, schema string) *sql.DB {
		cfg := mysql.NewConfig()
		cfg.User, cfg.Net, cfg.Addr, cfg.DBName = "root", "unix", socket, schema
		connector, err := mysql.NewConnector(cfg)
		if err != nil {
			t.Fatal(err)
		}
		db := sql.OpenDB(connector)
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open(t, "")
	for admin.PingContext(ctx) != nil {
		select {
		case <-done:
			t.Fatalf("mysqld exited during startup: %v", exitErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	var isolated bool
	if err := admin.QueryRowContext(ctx, `SELECT @@skip_networking AND @@socket = ? AND @@datadir = ?`, socket, filepath.Join(dir, "data")+"/").Scan(&isolated); err != nil || !isolated {
		t.Fatalf("cannot verify private server: %v", err)
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", socket
	return Server{Admin: admin, Open: open, DSN: cfg.FormatDSN()}
}
