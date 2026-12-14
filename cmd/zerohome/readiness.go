package main

import (
	"context"
	"database/sql"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type startupReadiness interface{ ready() bool }

// A successful claim query (including an empty queue) establishes startup,
// not delivery, ongoing queue health or provider reachability.
type queueReadiness struct{ polled atomic.Bool }

func (q *queueReadiness) ready() bool { return q == nil || q.polled.Load() }

type observedQueue struct {
	standaloneRepository
	ready *queueReadiness
}

func (q observedQueue) ClaimNotificationJobs(ctx context.Context, node string, now int64, limit int, lease int64) ([]store.NotificationClaim, error) {
	claims, err := q.standaloneRepository.ClaimNotificationJobs(ctx, node, now, limit, lease)
	if err == nil && ctx.Err() == nil {
		q.ready.polled.Store(true)
	}
	return claims, err
}

// Install only inside the post-startup serve callback. Its lifetime is canceled
// on shutdown or terminal worker failure, before HTTP drains.
func ordinaryReadiness(lifetime context.Context, next http.Handler, db *sql.DB, startup startupReadiness) http.Handler {
	var ping func(context.Context) error
	if db != nil {
		ping = db.PingContext
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/readyz" {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !dependenciesReady(r.Context(), lifetime, ping, startup) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

func dependenciesReady(request, lifetime context.Context, ping func(context.Context) error, startup startupReadiness) bool {
	if lifetime.Err() != nil || request.Err() != nil || startup != nil && !startup.ready() {
		return false
	}
	if ping == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(request, time.Second)
	defer cancel()
	stop := context.AfterFunc(lifetime, cancel)
	defer stop()
	return ping(ctx) == nil && ctx.Err() == nil && lifetime.Err() == nil && (startup == nil || startup.ready())
}
