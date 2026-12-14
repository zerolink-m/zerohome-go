// Package notify provides an explicitly invoked notification delivery core.
package notify

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Batch size, claim lease, and attempt limit follow the pinned Python worker.
const (
	batchLimit        = 20
	claimLease        = 60 * time.Second
	renewInterval     = claimLease / 3
	settlementTimeout = 5 * time.Second
	maxAttempts       = 5
)

var (
	ErrInvalidWorker = errors.New("invalid notification worker configuration")
	ErrBatchRunning  = errors.New("notification batch already running")
	ErrClaim         = errors.New("notification claim failed")
	ErrClaimLost     = errors.New("notification claim lost")
	ErrRenew         = errors.New("notification claim renewal failed")
	ErrLoad          = errors.New("notification load failed")
	ErrDelivery      = errors.New("notification delivery failed")
	ErrComplete      = errors.New("notification completion failed")
	ErrRetry         = errors.New("notification retry write failed")
)

// Queue is the existing store's write-fenced queue API. Queue operations must
// honor context cancellation. The worker does not enqueue, defer, or purge.
type Queue interface {
	ClaimNotificationJobs(context.Context, string, int64, int, int64) ([]store.NotificationClaim, error)
	RenewNotificationClaim(context.Context, store.NotificationClaim, int64, int64) (bool, error)
	CompleteNotificationJob(context.Context, store.NotificationClaim, int64) (bool, error)
	FailNotificationJob(context.Context, store.NotificationClaim, int64, int64, []int64) (bool, error)
}

var _ Queue = store.Store{}

// Source supplies the content and candidate recipients for the exact claim,
// including the IDs persisted by earlier attempts. The queue deliberately does
// not read out notification contents. Load must honor context cancellation.
type Source interface {
	Load(context.Context, store.NotificationClaim) (Job, error)
}

type Job struct {
	Message      Message
	RecipientIDs []int64
	DeliveredIDs []int64
}

type Message struct {
	Kind       string
	DeviceType string
	DeviceID   int64
	Text       string
	PhotoKey   string
	Photo      []byte // Optional prepared bytes from Source; read-only to Sink.
}

// Sink rechecks current access and preferences for each recipient before
// sending. It returns (true, nil) for a confirmed send, (false, nil) for a
// skip, or an error for a failed send. It must honor cancellation and must not
// start a send once the context is canceled. No transport is provided here.
type Sink interface {
	Deliver(context.Context, store.NotificationClaim, Message, int64) (bool, error)
}

// Worker supports explicit single batches or continuous polling. Do not copy it.
type Worker struct {
	queue       Queue
	source      Source
	sink        Sink
	nodeID      string
	concurrency int
	running     atomic.Bool
}

// NewWorker accepts a concurrency of 1 through 20. Dependencies must allow
// concurrent calls when concurrency exceeds one (and concurrent renewal even
// at one). No work starts until DeliverBatch or Run is called.
func NewWorker(queue Queue, source Source, sink Sink, nodeID string, concurrency int) (*Worker, error) {
	if queue == nil || source == nil || sink == nil || concurrency < 1 || concurrency > batchLimit ||
		nodeID == "" || !utf8.ValidString(nodeID) || utf8.RuneCountInString(nodeID) > 64 {
		return nil, ErrInvalidWorker
	}
	return &Worker{queue: queue, source: source, sink: sink, nodeID: nodeID, concurrency: concurrency}, nil
}

// Run polls synchronously and exclusively until cancellation, ownership loss,
// or retry exhaustion. The caller must cancel ctx on loss of external rights
// and wait for Run to return before releasing dependencies. Run joins the
// active batch (including any final progress write) and returns redacted errors.
// Retries poll the queue again; they never replay claims or bypass job backoff.
func (w *Worker) Run(ctx context.Context) error {
	if w == nil || ctx == nil {
		return ErrInvalidWorker
	}
	if !w.running.CompareAndSwap(false, true) {
		return ErrBatchRunning
	}
	defer w.running.Store(false)

	// Reserve w even during waits. Give DeliverBatch its own running guard
	// without copying the atomic or constructing any new dependencies.
	batch, err := NewWorker(w.queue, w.source, w.sink, w.nodeID, w.concurrency)
	if err != nil {
		return err
	}
	const idle = time.Second
	retries := [...]time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second}
	failures := 0
	for ctx.Err() == nil {
		n, err := batch.DeliverBatch(ctx)
		wait := idle
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, ErrClaimLost) || errors.Is(err, ErrRenew) ||
				errors.Is(err, ErrBatchRunning) || failures == len(retries) {
				return err
			}
			wait = retries[failures]
			failures++
		} else {
			failures = 0
			if n == batchLimit {
				continue
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// DeliverBatch handles at most 20 jobs, with one active recipient per job.
// It returns the number of jobs settled by the queue (sent, retry, or failed)
// and redacted errors; e.g., a settled retry may still report ErrDelivery.
// Cancellation stops the batch. A lost or unconfirmed job claim stops that
// job and prevents claiming another wave; independent claims in the current
// wave can finish. A caller with an external delivery right must cancel ctx
// when that right is lost; this core only renews job claims.
func (w *Worker) DeliverBatch(ctx context.Context) (int, error) {
	if !w.running.CompareAndSwap(false, true) {
		return 0, ErrBatchRunning
	}
	defer w.running.Store(false)

	handled := 0
	var failures []error
	for remaining := batchLimit; remaining > 0 && ctx.Err() == nil; {
		// Claim only as many jobs as can immediately start. No jobs sit in a
		// local queue while their claims age.
		limit := min(w.concurrency, remaining)
		claims, err := w.queue.ClaimNotificationJobs(ctx, w.nodeID, time.Now().Unix(), limit, int64(claimLease/time.Second))
		if err != nil || len(claims) > limit {
			if ctx.Err() == nil {
				failures = append(failures, ErrClaim)
			}
			break
		}
		if len(claims) == 0 {
			break
		}
		remaining -= len(claims)
		type outcome struct {
			settled bool
			err     error
		}
		results := make([]outcome, len(claims))
		var wave sync.WaitGroup
		for i, claim := range claims {
			wave.Go(func() {
				results[i].settled, results[i].err = w.deliver(ctx, claim)
			})
		}
		wave.Wait()
		lost := false
		for _, result := range results {
			if result.settled {
				handled++
			}
			if result.err != nil {
				failures = append(failures, result.err)
				lost = lost || errors.Is(result.err, ErrClaimLost) || errors.Is(result.err, ErrRenew)
			}
		}
		if lost {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		failures = append(failures, err)
	}
	return handled, errors.Join(failures...)
}

func (w *Worker) deliver(ctx context.Context, claim store.NotificationClaim) (bool, error) {
	if claim.NodeID != w.nodeID {
		return false, ErrClaimLost
	}
	// Confirm ownership before even loading the job. Continue renewing while
	// the source or sink is in flight, as in the pinned leased delivery path.
	started, expires, err := w.renew(ctx, claim)
	if err != nil {
		return false, err
	}
	work, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop, done := make(chan struct{}), make(chan struct{})
	var until atomic.Pointer[time.Time]
	until.Store(&expires)
	go func() {
		defer close(done)
		for {
			timer := time.NewTimer(time.Until(started.Add(renewInterval)))
			select {
			case <-work.Done():
				timer.Stop()
				return
			case <-stop:
				timer.Stop()
				return
			case <-timer.C:
			}
			// A delayed renewal cannot keep the sink running past its last
			// confirmed expiry, nor revive this attempt after that bound.
			op, finish := context.WithDeadline(work, *until.Load())
			next, expiry, err := w.renew(op, claim)
			if op.Err() == context.DeadlineExceeded {
				err = ErrClaimLost
			}
			finish()
			if err != nil {
				cancel(err)
				return
			}
			started = next
			until.Store(&expiry)
		}
	}()

	check := func() bool {
		if !time.Now().Before(*until.Load()) {
			cancel(ErrClaimLost)
		}
		return work.Err() == nil
	}
	var sent []int64
	var deliveryErr error
	if check() {
		sent, deliveryErr = w.send(work, claim, check)
		// A live read can detect loss before the next scheduled renewal.
		if deliveryErr == ErrClaimLost {
			cancel(ErrClaimLost)
		}
	}
	close(stop)
	<-done // Don't race a still-running renewal with settlement.
	if !check() {
		if ctx.Err() != nil {
			err = ctx.Err() // Do not expose a caller-supplied cancellation cause.
		} else {
			err = context.Cause(work)
		}
		if len(sent) == 0 {
			return false, err
		}
		// The store cannot checkpoint or defer. Attempt a normal fenced
		// failure only to save confirmed progress; a replaced claim rejects
		// it. Do not refund the attempt or complete interrupted delivery.
		settled, writeErr := w.fail(ctx, claim, sent)
		return settled, errors.Join(err, writeErr)
	}
	if deliveryErr != nil {
		settled, writeErr := w.fail(ctx, claim, sent)
		return settled, errors.Join(deliveryErr, writeErr)
	}
	complete, finish := context.WithTimeout(ctx, settlementTimeout)
	ok, err := w.queue.CompleteNotificationJob(complete, claim, time.Now().Unix())
	finish()
	settled, writeErr := settle(ok, err, ErrComplete)
	if err != nil && len(sent) > 0 {
		// If completion did not commit, try to save the sends for a retry.
		// If it did commit or a new owner took over, the original fence rejects it.
		var retryErr error
		settled, retryErr = w.fail(ctx, claim, sent)
		writeErr = errors.Join(writeErr, retryErr)
	}
	return settled, writeErr
}

func (w *Worker) renew(ctx context.Context, claim store.NotificationClaim) (time.Time, time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, time.Time{}, err
	}
	started := time.Now()
	op, cancel := context.WithTimeout(ctx, renewInterval)
	defer cancel()
	ok, err := w.queue.RenewNotificationClaim(op, claim, started.Unix(), int64(claimLease/time.Second))
	// Compute the persisted, whole-second expiry on the monotonic timeline.
	expires := started.Add(claimLease - time.Duration(started.Nanosecond()))
	switch {
	case ctx.Err() != nil:
		return started, expires, ctx.Err()
	case err != nil || op.Err() != nil:
		return started, expires, ErrRenew
	case !ok || !time.Now().Before(expires):
		return started, expires, ErrClaimLost
	default:
		return started, expires, nil
	}
}

func (w *Worker) send(ctx context.Context, claim store.NotificationClaim, check func() bool) ([]int64, error) {
	job, err := w.source.Load(ctx, claim)
	if errors.Is(err, store.ErrNotificationClaimUnavailable) || errors.Is(err, ErrClaimLost) {
		return nil, ErrClaimLost
	}
	if err != nil {
		return nil, ErrLoad
	}
	// Stable ordering and deduplication match the pinned motion worker. Skip
	// prior successes, but continue other recipients after an ordinary error.
	ids := slices.Clone(job.RecipientIDs)
	slices.Sort(ids)
	seen := make(map[int64]bool, len(job.DeliveredIDs))
	for _, id := range job.DeliveredIDs {
		seen[id] = true
	}
	var sent []int64
	var deliveryErr error
	for _, id := range slices.Compact(ids) {
		if !check() {
			break
		}
		if seen[id] {
			continue
		}
		delivered, err := w.sink.Deliver(ctx, claim, job.Message, id)
		if errors.Is(err, ErrClaimLost) {
			return sent, ErrClaimLost
		}
		if err != nil {
			deliveryErr = ErrDelivery
		} else if delivered {
			sent = append(sent, id)
		}
	}
	return sent, deliveryErr
}

func (w *Worker) fail(ctx context.Context, claim store.NotificationClaim, sent []int64) (bool, error) {
	if len(sent) > 0 {
		// Confirmed progress is worth a bounded write even during shutdown.
		ctx = context.WithoutCancel(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, settlementTimeout)
	defer cancel()
	ok, err := w.queue.FailNotificationJob(ctx, claim, time.Now().Unix(), maxAttempts, sent)
	return settle(ok, err, ErrRetry)
}

func settle(ok bool, err, redacted error) (bool, error) {
	if err != nil {
		return false, redacted
	}
	if !ok {
		return false, ErrClaimLost
	}
	return true, nil
}
