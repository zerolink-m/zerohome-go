//go:build linux && staging_cluster

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/zerolink-m/zerohome-go/internal/cluster/staging"
	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"golang.org/x/sys/unix"
)

func runStagingCluster(env []string) (retErr error) {
	cfg, err := parseStagingClusterConfig(env)
	if err != nil {
		return err
	}
	if err := auditStagingClusterFDs(); err != nil {
		return err
	}
	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, unix.SIGTERM)
	defer stopSignals()
	startup, stopStartup := context.WithTimeout(signalCtx, 10*time.Second)
	defer stopStartup()

	uid := os.Geteuid()
	if uid == 0 {
		return errors.New("CLI cluster staging must run unprivileged")
	}
	slot, err := openStagingClusterSlot(cfg, uint32(uid))
	if err != nil {
		return err
	}
	defer unix.Close(slot)
	// Refuse collisions locally, even if MySQL is not reachable.
	if err := checkStagingClusterUnusedSlot(slot); err != nil {
		return err
	}
	if err := stagingClusterStartupErr(startup); err != nil {
		return err
	}
	connector, err := mysql.NewConnector(cfg.mysql)
	if err != nil {
		return errors.New("CLI cluster staging could not configure the fixture MySQL connector")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	apps := &stagingClusterProcesses{}
	defer func() {
		retErr = errors.Join(retErr, apps.shutdown())
		// Run must finish its fenced release before the pool goes away. An
		// unjoined coordinator is a failed run, left to process teardown.
		if apps.coordinatorDone == nil {
			retErr = errors.Join(retErr, db.Close())
		}
	}()

	if err := checkStagingClusterDB(startup, db, cfg); err != nil {
		return errors.Join(stagingClusterStartupErr(startup), err)
	}
	handler, err := newStagingClusterHandler(cfg.version)
	if err != nil {
		return err
	}
	coordinator, err := staging.New(db, staging.Config{IdentityPath: cfg.identity, RequestedNodeID: cfg.node})
	if err != nil {
		return err
	}
	if err := stagingClusterStartupErr(startup); err != nil {
		return err
	}
	if err := claimStagingClusterSlot(slot); err != nil {
		return err
	}
	if err := stagingClusterStartupErr(startup); err != nil {
		return err
	}

	// A separate lifetime context lets startup complete without canceling
	// the coordinator. Its only cancellation source is our shutdown path.
	lifetime, cancelCoordinator := context.WithCancel(context.Background())
	apps.cancelCoordinator = cancelCoordinator
	coordinatorDone := make(chan error, 1)
	apps.coordinatorDone = coordinatorDone
	earliestStart := time.Now().Unix()
	go func() { coordinatorDone <- coordinator.Run(lifetime) }()
	if err := apps.waitForRegistration(startup, db, cfg.node, earliestStart); err != nil {
		return err
	}
	if err := apps.checkStartup(startup); err != nil {
		return err
	}

	ln, err := (&net.ListenConfig{}).Listen(startup, "tcp4", stagingClusterAddr)
	if err != nil {
		return fmt.Errorf("CLI cluster staging could not bind loopback: %w", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || !addr.IP.Equal(net.IPv4(127, 0, 0, 1)) || addr.IP.To4() == nil || addr.Port < 1 {
		return errors.Join(errors.New("CLI cluster staging did not bind IPv4 loopback"), ln.Close())
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, IdleTimeout: 10 * time.Second, DisableGeneralOptionsHandler: true}
	apps.server = srv
	serverDone := make(chan error, 1)
	apps.serverDone = serverDone
	serving := make(chan struct{})
	go func() { serverDone <- srv.Serve(&stagingClusterListener{Listener: ln, serving: serving}) }()

	select {
	case <-serving:
	case <-startup.Done():
	case err := <-apps.coordinatorDone:
		apps.coordinatorDone = nil
		return stagingClusterUnexpectedExit("coordinator", err)
	case err := <-apps.serverDone:
		apps.serverDone = nil
		return stagingClusterUnexpectedExit("HTTP server", err)
	}
	if err := apps.checkStartup(startup); err != nil {
		return err
	}
	if err := reportStagingClusterReady(1, addr.String()); err != nil {
		return err
	}
	stopStartup()
	select {
	case err := <-apps.coordinatorDone:
		apps.coordinatorDone = nil
		return stagingClusterUnexpectedExit("coordinator", err)
	case err := <-apps.serverDone:
		apps.serverDone = nil
		return stagingClusterUnexpectedExit("HTTP server", err)
	case <-signalCtx.Done():
		// Do not treat already completed components as a signal shutdown.
		if err := apps.checkComponents(); err != nil {
			return err
		}
		apps.signaled = true
		return nil
	}
}

// Signal that Serve registered its listener and reached the accept loop before
// reporting readiness. Only Serve calls Accept, so no additional lock is needed.
type stagingClusterListener struct {
	net.Listener
	serving chan struct{}
}

func (l *stagingClusterListener) Accept() (net.Conn, error) {
	if l.serving != nil {
		close(l.serving)
		l.serving = nil
	}
	return l.Listener.Accept()
}

func checkStagingClusterDB(ctx context.Context, db *sql.DB, cfg *stagingClusterConfig) error {
	var schema, socket, dataDir string
	var socketOnly bool
	if err := db.QueryRowContext(ctx, `SELECT DATABASE(), @@global.skip_networking, @@global.socket, @@global.datadir`).
		Scan(&schema, &socketOnly, &socket, &dataDir); err != nil || schema != stagingClusterDB || !socketOnly ||
		socket != cfg.socket || (dataDir != cfg.dataDir && dataDir != cfg.dataDir+"/") {
		return errors.New("CLI cluster staging requires the socket-only fixture MySQL schema, socket and scratch datadir")
	}
	for _, query := range []string{
		"SELECT node_id, started_at, heartbeat_at, capabilities, configuration, address, version FROM nodes LIMIT 0",
		"SELECT id, `function`, resource_id, owner_node_id, generation, expires_at, updated_at, holder, motion_active, transfer_node_id, transfer_expires_at FROM assignments LIMIT 0",
	} {
		rows, err := db.QueryContext(ctx, query)
		if err != nil || rows.Close() != nil {
			return errors.New("CLI cluster staging requires the nodes and assignments fixture tables and columns")
		}
	}
	return nil
}

func newStagingClusterHandler(version string) (http.Handler, error) {
	api, err := httpapi.New(version)
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path != "/v1/health" && path != "/v1/version" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		api.ServeHTTP(w, r)
	}), nil
}

func reportStagingClusterReady(fd int, addr string) error {
	// A single record is well below PIPE_BUF. Raw Write returns EPIPE, and a
	// stalled reader returns EAGAIN: neither is allowed to bypass cleanup.
	record := []byte("READY " + addr + "\n")
	if n, err := unix.Write(fd, record); err != nil || n != len(record) {
		return errors.New("CLI cluster staging could not report readiness")
	}
	return nil
}

type stagingClusterProcesses struct {
	cancelCoordinator context.CancelFunc
	coordinatorDone   <-chan error
	server            *http.Server
	serverDone        <-chan error
	signaled          bool
}

func (p *stagingClusterProcesses) waitForRegistration(ctx context.Context, db *sql.DB, node string, earliestStart int64) error {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := p.checkStartup(ctx); err != nil {
			return err
		}
		var id, marker, capabilities, version string
		var started, heartbeat int64
		err := db.QueryRowContext(ctx, `SELECT node_id, JSON_UNQUOTE(JSON_EXTRACT(configuration, '$.identity_id')),
 capabilities, version, started_at, heartbeat_at FROM nodes WHERE node_id = ?`, node).
			Scan(&id, &marker, &capabilities, &version, &started, &heartbeat)
		if err == nil {
			if id != node || marker != node || capabilities != "{}" || version != "staging-cluster" || started <= 0 || started < earliestStart || heartbeat < started {
				return errors.New("CLI cluster staging observed an invalid node registration")
			}
			return nil
		}
		if err != sql.ErrNoRows {
			return errors.Join(p.checkStartup(ctx), errors.New("CLI cluster staging could not read node registration"))
		}
		select {
		case err := <-p.coordinatorDone:
			p.coordinatorDone = nil
			return stagingClusterUnexpectedExit("coordinator", err)
		case <-ctx.Done():
			return stagingClusterStartupErr(ctx)
		case <-ticker.C:
		}
	}
}

func (p *stagingClusterProcesses) checkStartup(ctx context.Context) error {
	return errors.Join(p.checkComponents(), stagingClusterStartupErr(ctx))
}

func stagingClusterStartupErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("CLI cluster staging startup interrupted or timed out: %w", err)
	}
	return nil
}

func (p *stagingClusterProcesses) checkComponents() error {
	var failed error
	select {
	case err := <-p.coordinatorDone:
		p.coordinatorDone = nil
		failed = stagingClusterUnexpectedExit("coordinator", err)
	default:
	}
	select {
	case err := <-p.serverDone:
		p.serverDone = nil
		failed = errors.Join(failed, stagingClusterUnexpectedExit("HTTP server", err))
	default:
	}
	return failed
}

func stagingClusterUnexpectedExit(component string, err error) error {
	if err == nil {
		return fmt.Errorf("CLI cluster staging %s stopped unexpectedly", component)
	}
	return fmt.Errorf("CLI cluster staging %s stopped unexpectedly: %w", component, err)
}

func (p *stagingClusterProcesses) shutdown() (failed error) {
	if p.cancelCoordinator != nil {
		p.cancelCoordinator()
	}
	joinCtx, cancelJoin := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancelJoin()
	if p.server != nil {
		drainCtx, cancelDrain := context.WithTimeout(joinCtx, 2*time.Second)
		err := p.server.Shutdown(drainCtx)
		cancelDrain()
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("CLI cluster staging HTTP drain: %w", err), p.server.Close())
		}
	}
	for p.coordinatorDone != nil || p.serverDone != nil {
		select {
		case err := <-p.coordinatorDone:
			p.coordinatorDone = nil
			// Match only the exact value. An error joining cancellation with
			// a failed stop/release is not a successful signal shutdown.
			if !p.signaled || err != context.Canceled {
				failed = errors.Join(failed, stagingClusterUnexpectedExit("coordinator", err))
			}
		case err := <-p.serverDone:
			p.serverDone = nil
			if err != http.ErrServerClosed {
				failed = errors.Join(failed, stagingClusterUnexpectedExit("HTTP server", err))
			}
		case <-joinCtx.Done():
			return errors.Join(failed, errors.New("CLI cluster staging shutdown timed out before joining its components"))
		}
	}
	return failed
}
