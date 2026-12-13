package main

import (
	"context"
	"database/sql"
	"log"
	"time"
)

// Cluster staging has a separate entry point; media staging shares run().
func sessionCleanupRequested(flag string, db *sql.DB, staging *stagingCLIConfig) bool {
	return flag == "1" && db != nil && staging == nil
}

// Run immediately, then wait a full interval after each attempt. The caller
// must stop and join this worker before closing the shared database pool.
func startSessionCleanup(parent context.Context, interval time.Duration, cleanup func(context.Context, time.Time) error) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			attempt, stop := context.WithTimeout(ctx, 10*time.Second)
			err := cleanup(attempt, time.Now())
			stop()
			if err != nil && ctx.Err() == nil {
				log.Print("session cleanup failed; will retry next interval")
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
