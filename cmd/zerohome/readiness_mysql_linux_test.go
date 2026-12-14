package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmysql"
)

// ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -run '^TestReadinessMySQL$' ./cmd/zerohome
// Exercise the post-startup handler stack, not run()'s migrated-schema gate.
func TestReadinessMySQL(t *testing.T) {
	private := testmysql.Start(t)
	db := private.Open(t, "")
	db.SetMaxIdleConns(0) // Each probe must reconnect through the private socket.
	var socket string
	if err := private.Admin.QueryRowContext(t.Context(), "SELECT @@socket").Scan(&socket); err != nil {
		t.Fatal(err)
	}
	repo := ordinaryRepository(store.Store{DB: db}, nil)
	api, err := httpapi.NewWithAccountsAndMedia("", repo, httpapi.AuthConfig{}, httpapi.MediaConfig{})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ready := ordinaryReadiness(ctx, api, db, nil)
	// Hold one request on each route until Shutdown has closed the listener.
	entered := make(chan struct{}, 2)
	draining := make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "hold" {
			entered <- struct{}{}
			select {
			case <-draining:
			case <-r.Context().Done():
				return
			}
		}
		ready.ServeHTTP(w, r)
	})}
	srv.RegisterOnShutdown(func() { close(draining) })
	done := make(chan error, 1)
	go func() { done <- serveHTTP(ctx, srv, ln, nil, nil) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	client := &http.Client{Transport: &http.Transport{}, Timeout: 4 * time.Second}
	defer client.CloseIdleConnections()
	probe := func(path string, want int, health bool) {
		resp, err := client.Get("http://" + ln.Addr().String() + path)
		if err != nil {
			t.Error(err)
			return
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Errorf("%s: status %d, want %d, read error %v", path, resp.StatusCode, want, err)
		}
		if health {
			var envelope struct {
				Code string
				Data struct{ Status string }
			}
			if json.Unmarshal(body, &envelope) != nil || envelope.Code != "000" || envelope.Data.Status != "ok" || resp.Header.Get("Cursed-Version") != httpapi.CursedVersion {
				t.Error("health envelope changed")
			}
		} else if len(body) != 0 || resp.Header.Get("Cache-Control") != "no-store" {
			t.Error("readiness must be empty and uncached")
		}
	}
	check := func(status int) {
		probe("/readyz", status, false)
		probe("/v1/health", 200, true)
	}
	check(200)
	// Disconnect only this disposable server's socket; leave the pool open.
	if err := os.Rename(socket, socket+".offline"); err != nil {
		t.Fatal(err)
	}
	check(503)
	if err := os.Rename(socket+".offline", socket); err != nil {
		t.Fatal(err)
	}
	check(200)
	var requests sync.WaitGroup
	requests.Go(func() { probe("/readyz?hold", 503, false) })
	requests.Go(func() { probe("/v1/health?hold", 200, true) })
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Error("requests did not reach drain barrier")
		}
	}
	cancel()
	requests.Wait()
}
