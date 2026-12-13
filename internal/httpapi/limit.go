package httpapi

import (
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	capacity        = 300
	refillPerSecond = 5
	bucketTTL       = 10 * time.Minute
	maxBuckets      = 32768
)

type bucket struct {
	balance float64
	last    time.Time
}

type pointLimiter struct {
	mu          sync.Mutex
	buckets     map[string]bucket
	nextCleanup time.Time
	// A shared overflow bucket keeps memory bounded under high client churn.
	overflow bucket
}

func (l *pointLimiter) take(ip string, now time.Time, capacity, refillPerSecond float64) (remaining, retry float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !now.Before(l.nextCleanup) {
		for k, b := range l.buckets {
			if now.Sub(b.last) > bucketTTL {
				delete(l.buckets, k)
			}
		}
		l.nextCleanup = now.Add(time.Minute)
	}
	b, exists := l.buckets[ip]
	overflow := !exists && len(l.buckets) >= maxBuckets
	if overflow {
		b = l.overflow
	}
	if b.last.IsZero() {
		b.balance = capacity
	} else {
		b.balance = min(capacity, b.balance+max(0, now.Sub(b.last).Seconds())*refillPerSecond)
	}
	b.last = now
	if b.balance >= 1 {
		b.balance--
	} else {
		retry = (1 - b.balance) / refillPerSecond
	}
	if overflow {
		l.overflow = b
	} else {
		if l.buckets == nil {
			l.buckets = make(map[string]bucket)
		}
		l.buckets[ip] = b
	}
	return b.balance, retry
}

func writeLimitHeaders(h http.Header, now time.Time, remaining, retry, capacity, refillPerSecond float64) {
	if retry > 0 {
		remaining = 0
		s := strconv.Itoa(int(retry) + 1)
		h.Set("Retry-After", s)
		h.Set("Cursed-Retry-After", s)
	}
	reset := int64(math.Floor(float64(now.Unix()) + float64(now.Nanosecond())/1e9 + (capacity-remaining)/refillPerSecond))
	limit := strconv.Itoa(int(capacity))
	h.Set("Cursed-Rate-Limit-Limit", limit)
	h.Set("Cursed-Rate-Limit-Remaining", strconv.Itoa(int(remaining)))
	h.Set("Cursed-Rate-Limit-Reset", strconv.FormatInt(reset, 10))
	h.Set("Cursed-Rate-Limit-Policy", limit+";w="+strconv.Itoa(int(math.Round(capacity/refillPerSecond))))
}
