package main

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestSessionCleanupRequested(t *testing.T) {
	db := new(sql.DB)
	for _, flag := range []string{"", "0", "true", " 1", "1"} {
		if sessionCleanupRequested(flag, db, nil) != (flag == "1") ||
			sessionCleanupRequested(flag, nil, nil) || sessionCleanupRequested(flag, db, &stagingCLIConfig{}) {
			t.Fatalf("incorrect cleanup gate for %q", flag)
		}
	}
}

func TestCleanupRetryAndShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	calls := 0
	var stopped bool
	stop := startCleanup(ctx, "notification job", time.Millisecond, func(attempt context.Context, now time.Time) error {
		calls++
		if _, ok := attempt.Deadline(); !ok || now.IsZero() {
			t.Error("missing attempt timeout or timestamp")
		}
		if calls == 1 {
			return errors.New("synthetic failure")
		}
		close(started)
		<-attempt.Done()
		stopped = errors.Is(attempt.Err(), context.Canceled)
		return attempt.Err()
	})
	defer stop()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not retry")
	}
	cancel()
	stop()
	if calls != 2 || !stopped {
		t.Fatalf("calls=%d, joined canceled pass=%v", calls, stopped)
	}
}

func TestCleanupAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stop := startCleanup(ctx, "notification job", time.Hour, func(context.Context, time.Time) error {
		t.Error("ran cleanup after cancellation")
		return nil
	})
	stop()
}

func TestNotifyCleanupRequested(t *testing.T) {
	for _, flag := range []string{"", "0", "true", " 1", "1"} {
		if notifyCleanupRequested([]string{notifyCleanupEnv + "=" + flag}) != (flag == "1") {
			t.Fatalf("flag %q", flag)
		}
	}
	for _, conflict := range []string{"ZEROHOME_NODE_ID=x", "ZEROHOME_CLUSTER_ENABLED=1", stagingCLIEnableEnv + "=1", "ZEROHOME_MEDIA_WORKER=isolated-v1", connectionDeleteEnv + "=1"} {
		if notifyCleanupRequested([]string{notifyCleanupEnv + "=1", conflict}) {
			t.Fatal(conflict)
		}
	}
}
