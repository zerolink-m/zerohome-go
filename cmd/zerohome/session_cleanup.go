package main

import (
	"context"
	"database/sql"
	"log"
	"strings"
	"time"
)

const notifyCleanupEnv = "ZEROHOME_ENABLE_NOTIFY_JOB_CLEANUP"

func notifyCleanupRequested(env []string) bool {
	enabled := false
	for _, entry := range env {
		key, value, _ := strings.Cut(entry, "=")
		switch {
		case key == notifyCleanupEnv:
			if value != "1" {
				return false
			}
			enabled = true
		case strings.HasPrefix(key, "ZEROHOME_CLUSTER"), strings.HasPrefix(key, "ZEROHOME_NODE_"), strings.HasPrefix(key, "ZEROHOME_MEDIA_"), strings.HasPrefix(key, "ZEROHOME_STAGING_"), strings.HasPrefix(key, "ZEROHOME_ALLOW_QUIESCENT_") && value == "1":
			return false
		}
	}
	return enabled
}

// Cluster staging has a separate entry point; media staging shares run().
func sessionCleanupRequested(flag string, db *sql.DB, staging *stagingCLIConfig) bool {
	return flag == "1" && db != nil && staging == nil
}

// Run immediately, then wait a full interval after each attempt. The caller
// must stop and join this worker before closing the shared database pool.
func startCleanup(parent context.Context, name string, interval time.Duration, cleanup func(context.Context, time.Time) error) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			attempt, stop := context.WithTimeout(ctx, 10*time.Second)
			err := cleanup(attempt, time.Now())
			stop()
			if err != nil && ctx.Err() == nil {
				log.Print(name, " cleanup failed; will retry next interval")
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
