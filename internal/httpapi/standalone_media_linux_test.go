package httpapi

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workersupervisor"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

func TestStandaloneMediaTransportRequired(t *testing.T) {
	for _, tr := range []StandaloneMediaTransport{
		{Pin: func(context.Context, store.StandaloneCamera, store.CameraStreamSource) (workersupervisor.Generation, error) {
			panic("pin")
		}},
		{Launcher: func(context.Context, store.StandaloneCamera) (*exec.Cmd, error) { panic("launch") }},
	} {
		if h, run, err := NewWithAccountsAndStandaloneMediaWorkers(t.Context(), "", store.Store{}, AuthConfig{}, MediaConfig{}, nil, tr); h != nil || run != nil || err != workersupervisor.ErrBinding {
			t.Fatal("accepted incomplete transport")
		}
	}
}

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -race -run '^TestStandaloneMediaWorkersMySQL$' ./internal/httpapi
func TestStandaloneMediaWorkersMySQL(t *testing.T) {
	mysql := testmysql.Start(t)
	if _, err := mysql.Admin.ExecContext(t.Context(), `CREATE DATABASE media`); err != nil {
		t.Fatal(err)
	}
	db := mysql.Open(t, "media")
	repo := store.Store{DB: db}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	execSQL := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	execSQL("CREATE TABLE global_settings (`key` VARCHAR(64), value JSON)")
	execSQL(`INSERT INTO global_settings VALUES ('CLUSTER_ENABLED','false')`)
	execSQL(`CREATE TABLE users (id INT PRIMARY KEY, role VARCHAR(16))`)
	execSQL(`INSERT INTO users VALUES (5,'admin')`)
	execSQL(`CREATE TABLE sessions (id INT PRIMARY KEY, uid INT, last_seen BIGINT, token_hash CHAR(64), ua VARCHAR(64))`)
	execSQL(`INSERT INTO sessions VALUES (1,5,1000,SHA2(?,256),'fixture-UA')`, localHLSTestSession)
	execSQL(`CREATE TABLE connection_resources (id INT, connection_id INT, available INT)`)
	execSQL(`CREATE TABLE connections (id INT, enabled INT)`)
	execSQL(`CREATE TABLE cams (id INT PRIMARY KEY, owner INT, enabled INT, connection_resource_id INT, protocol VARCHAR(20), address VARCHAR(255), port INT, path TEXT, username VARCHAR(255), password VARCHAR(255))`)
	execSQL(`INSERT INTO cams VALUES (42,5,1,NULL,'rtsp','first.invalid',554,'/live','',''),(43,6,1,NULL,'rtsp','second.invalid',8554,'/stream','fixture','never-echo')`)
	list := []store.StandaloneCamera{{CameraID: 42, OwnerID: 5}, {CameraID: 43, OwnerID: 6}}
	var pins, launches, releases atomic.Int32
	transport := StandaloneMediaTransport{
		Pin: func(_ context.Context, c store.StandaloneCamera, src store.CameraStreamSource) (workersupervisor.Generation, error) {
			pins.Add(1)
			actual := store.CameraStreamSource{Address: "first.invalid", Port: 554, Path: "/live"}
			if c == list[1] {
				actual = store.CameraStreamSource{Address: "second.invalid", Port: 8554, Path: "/stream", Username: "fixture", Password: "never-echo"}
			}
			if src != actual {
				return workersupervisor.Generation{}, workersupervisor.ErrBinding
			}
			header, err := workerpipe.EncodeHeader(c.CameraID, actual)
			return workersupervisor.Generation{Binding: header, Feed: func(context.Context, io.Writer) error { return nil }, Release: func() error { releases.Add(1); return nil }}, err
		},
		Launcher: func(context.Context, store.StandaloneCamera) (*exec.Cmd, error) {
			launches.Add(1)
			return nil, io.EOF // never execute a worker
		},
	}
	build := func(cameras []store.StandaloneCamera, tr StandaloneMediaTransport) (*cliMediaHTTP, func(context.Context) error) {
		t.Helper()
		h, run, err := NewWithAccountsAndStandaloneMediaWorkers(ctx, "", repo, AuthConfig{}, MediaConfig{}, cameras, tr)
		if err != nil {
			t.Fatal(err)
		}
		handler := h.(*cliMediaHTTP)
		handler.server.now = func() time.Time { return localHLSTestNow }
		return handler, run
	}
	h, run := build(list, transport)
	if pins.Load() != 0 || launches.Load() != 0 {
		t.Fatal("construction started transport")
	}
	// Drive validated callbacks in-process; no worker process or camera I/O.
	sources, err := repo.ResolveStandaloneSources(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	viewers := make(chan struct{}, cliMediaClients)
	pin := func(c store.StandaloneCamera) (workersupervisor.Generation, error) {
		attempt, stop := context.WithCancelCause(ctx)
		t.Cleanup(func() { stop(nil) })
		b := transport.binding(repo, c, sources[c.CameraID])
		return b.mediaPin(viewers, h.pipes[c.CameraID], stop)(attempt)
	}
	start := func(c store.StandaloneCamera, seq int) workersupervisor.Generation {
		t.Helper()
		g, err := pin(c)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range []stagingpipe.Record{cliPipeInit(), cliPipeFragment(uint32(seq)), cliPipeSnapshot(seq, 1)} {
			if err := g.Accept(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		return g
	}
	check := func(id string, seq int) {
		t.Helper()
		rr := supervisedGET(t, ctx, h, "/v1/cams/"+id+"/hls/playlist.m3u8", localHLSTestSession, nil)
		if rr.Code != 200 || rr.Body.String() != cliPipeSnapshot(seq, 1).Snapshot.Playlist {
			t.Fatalf("camera %s: unexpected playlist (%d)", id, rr.Code)
		}
	}
	a, b := start(list[0], 1), start(list[1], 2)
	check("42", 1)
	check("43", 2)
	if err := a.Release(); err != nil {
		t.Fatal(err)
	}
	execSQL(`UPDATE cams SET owner=9 WHERE id=42`)
	if _, err := pin(list[0]); err != workersupervisor.ErrBinding || pins.Load() != 2 {
		t.Fatal("stale owner reached transport")
	}
	check("43", 2)
	if err := b.Release(); err != nil {
		t.Fatal(err)
	}
	b = start(list[1], 3)
	check("43", 3)
	if err := b.Release(); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx); !errors.Is(err, workersupervisor.ErrBinding) || !errors.Is(err, workersupervisor.ErrLauncher) || launches.Load() != 1 || releases.Load() != 4 {
		t.Fatalf("unexpected supervisor results: %v", err)
	}

	// Hold the synthetic launcher at the generation boundary. No viewers,
	// producer callbacks or worker exits can trigger these cancellations.
	execSQL(`UPDATE cams SET owner=5 WHERE id=42`)
	for _, change := range []string{"owner", "password", "cluster", "database unavailable", "shutdown"} {
		t.Run(change, func(t *testing.T) {
			parent, shutdown := context.WithCancel(ctx)
			defer shutdown()
			entered := make(chan struct{}, 2)
			var peer context.Context
			released := make(chan int64, 2)
			tr := StandaloneMediaTransport{
				Pin: func(_ context.Context, c store.StandaloneCamera, src store.CameraStreamSource) (workersupervisor.Generation, error) {
					header, err := workerpipe.EncodeHeader(c.CameraID, src)
					return workersupervisor.Generation{Binding: header, Feed: func(context.Context, io.Writer) error { return nil }, Release: func() error {
						released <- c.CameraID
						if change == "password" {
							return io.ErrClosedPipe
						}
						return nil
					}}, err
				},
				Launcher: func(attempt context.Context, camera store.StandaloneCamera) (*exec.Cmd, error) {
					if camera.CameraID == 43 {
						peer = attempt
					}
					entered <- struct{}{}
					<-attempt.Done()
					return nil, attempt.Err()
				},
			}
			cameras := list[:1]
			if change == "owner" {
				cameras = list
			}
			_, start := build(cameras, tr)
			done := make(chan error, 1)
			go func() { done <- start(parent) }()
			for range cameras {
				select {
				case <-entered:
				case <-time.After(4 * time.Second):
					t.Fatal("idle generation did not start")
				}
			}
			want := workersupervisor.ErrBinding
			switch change {
			case "owner":
				execSQL(`UPDATE cams SET owner=9 WHERE id=42`)
			case "password":
				execSQL(`UPDATE cams SET password='rotated' WHERE id=42`)
				want = workersupervisor.ErrCleanup
			case "cluster":
				execSQL(`UPDATE global_settings SET value='true'`)
			case "database unavailable":
				// Temporarily exhaust the pool, without stopping the private server.
				db.SetMaxOpenConns(1)
				defer db.SetMaxOpenConns(0)
				conn, err := db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
			case "shutdown":
				want = context.Canceled
				shutdown()
			}
			select {
			case id := <-released:
				if id != 42 {
					t.Fatal("wrong camera stopped")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("idle lease was not revoked")
			}
			if change == "owner" {
				if peer == nil || peer.Err() != nil {
					t.Fatal("peer stopped")
				}
				shutdown()
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) || len(released) != len(cameras)-1 {
					t.Fatalf("shutdown: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("monitor did not join")
			}
		})
		execSQL(`UPDATE cams SET owner=5, password='' WHERE id=42`)
		execSQL(`UPDATE global_settings SET value='false'`)
	}

	// Mutations during pinning must prevent launch and release the lease.
	for _, stmt := range []string{`UPDATE cams SET password='changed' WHERE id=43`, `UPDATE global_settings SET value='true'`, "pin error", "cleanup error", `DROP TABLE cams`} {
		tr := transport
		tr.Pin = func(ctx context.Context, c store.StandaloneCamera, src store.CameraStreamSource) (workersupervisor.Generation, error) {
			g, err := transport.Pin(ctx, c, src)
			if stmt == "cleanup error" {
				release := g.Release
				g.Release = func() error { _ = release(); return io.ErrClosedPipe }
				return g, io.ErrUnexpectedEOF
			}
			if stmt == "pin error" {
				return g, io.ErrUnexpectedEOF
			}
			execSQL(stmt)
			return g, err
		}
		_, run := build(list[1:], tr)
		before := releases.Load()
		want := workersupervisor.ErrBinding
		if stmt == "cleanup error" {
			want = workersupervisor.ErrCleanup
		}
		if err := run(ctx); err != want || launches.Load() != 1 || releases.Load() != before+1 {
			t.Fatalf("invalid pin was not rejected and released: %v", err)
		}
		if stmt == `DROP TABLE cams` {
			break
		}
		execSQL(`UPDATE cams SET password='never-echo' WHERE id=43`)
		execSQL(`UPDATE global_settings SET value='false'`)
	}
}

func TestStandaloneMediaMonitorRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, revoke := context.WithCancelCause(t.Context())
		defer revoke(nil)
		checking := make(chan struct{})
		joined := false
		release := monitorSource(parent, func(check context.Context) error {
			close(checking)
			<-check.Done()
			joined = true
			return check.Err()
		}, revoke, func() error {
			if !joined {
				t.Fatal("released before probe joined")
			}
			return io.ErrClosedPipe
		})
		<-checking
		if err := release(); err != io.ErrClosedPipe || parent.Err() != nil {
			t.Fatal("normal release revoked supervisor or lost cleanup failure")
		}
	})
}

func TestStandaloneMediaMonitorPeriodic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, revoke := context.WithCancelCause(t.Context())
		defer revoke(nil)
		checks := 0
		release := monitorSource(parent, func(probe context.Context) error {
			checks++
			if checks < 3 {
				return nil
			}
			<-probe.Done()
			return probe.Err()
		}, revoke, func() error { return nil })
		select {
		case <-parent.Done():
		case <-time.After(6 * time.Second):
			t.Fatal("periodic checks did not time out")
		}
		if release() != nil || checks != 3 || context.Cause(parent) != workersupervisor.ErrBinding {
			t.Fatal("expected terminal revocation after consecutive healthy checks")
		}
	})
}
