package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type readinessConnector struct{ driver.Connector }

func (readinessConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, errors.New("private DSN")
}

func TestOrdinaryReadiness(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(202) })
	check := func(h http.Handler, method, path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != want || w.Body.Len() != 0 || want != 202 && w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s: unexpected response %d", method, path, w.Code)
		}
	}
	h := ordinaryReadiness(ctx, next, nil, nil)
	check(h, "GET", "/readyz", 200)
	check(h, "HEAD", "/readyz", 405)
	check(h, "POST", "/readyz", 405)
	check(h, "GET", "/readyz/", 202)
	check(h, "GET", "/%72eadyz", 202)
	db := sql.OpenDB(readinessConnector{})
	defer db.Close()
	check(ordinaryReadiness(ctx, next, db, nil), "GET", "/readyz", 503)
	cancel()
	check(h, "GET", "/readyz", 503)
	check(h, "GET", "/v1/health", 202)
}

func TestReadinessPing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ping := func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != time.Second {
				t.Fatal("missing bounded ping")
			}
			return nil
		}
		if !dependenciesReady(t.Context(), ctx, ping, nil) {
			t.Fatal("healthy ping rejected")
		}
		blocked := func(op context.Context) error { <-op.Done(); return nil }
		if dependenciesReady(t.Context(), ctx, blocked, nil) {
			t.Fatal("accepted late success")
		}
		start := time.Now()
		if dependenciesReady(t.Context(), ctx, func(op context.Context) error {
			cancel()
			return blocked(op)
		}, nil) || !start.Equal(time.Now()) {
			t.Fatal("drain did not interrupt ping")
		}
	})
}

type readinessQueue struct {
	standaloneRepository
	err error
}

func (q *readinessQueue) ClaimNotificationJobs(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error) {
	return nil, q.err
}

func TestReadinessFirstPoll(t *testing.T) {
	poll := new(queueReadiness)
	repo := &readinessQueue{err: errors.New("private queue error")}
	q := observedQueue{repo, poll}
	ctx := t.Context()
	for _, want := range []bool{false, true, true} {
		_, _ = q.ClaimNotificationJobs(ctx, "test", 1, 1, 1)
		if dependenciesReady(ctx, ctx, nil, poll) != want {
			t.Fatalf("unexpected first poll state, want %v", want)
		}
		if want {
			repo.err = errors.New("later error")
		} else {
			repo.err = nil
		}
	}
}
