// Package runtime explicitly reconciles local cluster workers from injected
// snapshots. It does not register nodes, read configuration, or activate work
// in the application.
package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/schedule"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
)

var ErrRunning = errors.New("cluster runtime already running")

// Snapshot contains effective local capabilities and camera selector results.
// A disabled function has no desired work. For an enabled camera function, a
// missing CameraIDs entry is unknown (leave existing workers alone), whereas
// a present empty entry is authoritative (stop all its workers).
// Camera IDs must already reflect any caller-applied placement policy. This
// runtime only requests and drains reservations when explicitly enabled.
type Snapshot struct {
	Enabled   map[string]bool
	CameraIDs map[string][]int64
}

// SnapshotFunc supplies desired work, not lease ownership. It runs serially
// with a deadline and must honor context cancellation. The returned maps and
// slices must not be changed until the next call. Errors (including timeout)
// invalidate the whole pass; current workers continue under their own leases.
type SnapshotFunc func(context.Context) (Snapshot, error)

type Config struct {
	Worker          worker.Config
	Interval        time.Duration // Delay after each reconciliation pass.
	SnapshotTimeout time.Duration
	// HandoffHeartbeatInterval opts into camera reservations and voluntary
	// drains. Use the cluster heartbeat period in whole seconds; zero disables.
	// Requires a handoff-capable repository and authoritative camera selections.
	HandoffHeartbeatInterval time.Duration
	// OnError, if set, observes snapshot and worker errors serially. It must
	// return promptly, including during shutdown. Lease refusal is not an error.
	OnError func(error)
}

// Runtime owns one lease runner. Construct it with New and do not copy it.
type Runtime struct {
	runner   *worker.Runner
	handoffs *handoffRepo
	cfg      Config
	snapshot SnapshotFunc
	hooks    map[string]func() worker.Hooks
	running  atomic.Bool
	// A supervised node cannot wait for the next snapshot to notice a fatal
	// job error. The serial report (including cleanup errors) still runs at join.
	fail context.CancelCauseFunc
}

// New binds hooks by function; the lease passed to the hooks identifies the
// resource. Hooks and repository operations can run concurrently across keys.
// For MySQL pass a store.ClusterLeaseDBClock, not the pinned caller-timed API.
// A desired function with no hooks is reported and skipped. New starts no work.
func New(repo worker.Repository, cfg Config, snapshot SnapshotFunc, hooks map[string]worker.Hooks) (*Runtime, error) {
	builders := make(map[string]func() worker.Hooks, len(hooks))
	for function, h := range hooks {
		if function == "" || h.Start == nil || h.Stop == nil {
			return nil, fmt.Errorf("invalid cluster runtime hooks for %q", function)
		}
		builders[function] = func() worker.Hooks { return h }
	}
	return newWithHooks(repo, cfg, snapshot, builders)
}

func newWithHooks(repo worker.Repository, cfg Config, snapshot SnapshotFunc, hooks map[string]func() worker.Hooks) (*Runtime, error) {
	if snapshot == nil || cfg.Interval <= 0 || cfg.SnapshotTimeout <= 0 {
		return nil, errors.New("invalid cluster runtime configuration")
	}
	var handoffs *handoffRepo
	if heartbeat := cfg.HandoffHeartbeatInterval; heartbeat != 0 {
		db, ok := repo.(handoffStore)
		if !ok || heartbeat < time.Second || heartbeat%time.Second != 0 {
			return nil, errors.New("invalid cluster runtime camera handoff configuration")
		}
		handoffs = &handoffRepo{db, int64(heartbeat / time.Second)}
		repo = handoffs
	}
	runner, err := worker.New(repo, cfg.Worker)
	if err != nil {
		return nil, err
	}
	return &Runtime{runner: runner, handoffs: handoffs, cfg: cfg, snapshot: snapshot, hooks: hooks}, nil
}

type job struct {
	cameraJob
	cancel context.CancelFunc
	done   chan struct{}
	err    error // Read only after done closes.
}

// Run reconciles immediately and then periodically. It retries still-desired
// jobs on later passes, never overlapping a previous lifecycle for a key.
// Cancellation cancels and joins all worker.Run calls before returning ctx.Err().
// As with worker.Run, hooks must cooperate; a stop timeout is not confirmation
// that the underlying work has stopped, and that key stays fenced by the runner.
func (r *Runtime) Run(ctx context.Context) error {
	if !r.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	defer r.running.Store(false)
	jobs := make(map[worker.Key]*job)
	defer func() {
		keys := orderedKeys(jobs)
		for _, key := range keys {
			jobs[key].cancel()
		}
		for _, key := range keys {
			<-jobs[key].done
			r.reportJob(key, jobs[key].err)
		}
	}()

	for ctx.Err() == nil {
		r.reconcile(ctx, jobs)
		if ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(r.cfg.Interval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

func (r *Runtime) reconcile(ctx context.Context, jobs map[worker.Key]*job) {
	op, cancel := context.WithTimeout(ctx, r.cfg.SnapshotTimeout)
	snapshot, err := r.snapshot(op)
	// Do not apply a late result, even if the deadline timer has not run yet.
	deadline, _ := op.Deadline()
	if opErr := op.Err(); opErr != nil {
		err = opErr
	} else if !time.Now().Before(deadline) {
		err = context.DeadlineExceeded
	}
	cancel()
	if ctx.Err() != nil {
		return
	}

	keys := orderedKeys(jobs)
	for _, key := range keys {
		j := jobs[key]
		select {
		case <-j.done:
			j.cancel()
			delete(jobs, key)
			r.reportJob(key, j.err)
		default:
		}
	}
	if err != nil {
		r.report(fmt.Errorf("cluster runtime snapshot: %w", err))
		return
	}

	// Include draining jobs in held so a key that becomes desired again
	// cannot start until its old runner invocation has returned.
	held := make(map[string][]int64)
	for _, key := range keys {
		if jobs[key] != nil {
			held[key.Function] = append(held[key.Function], key.ResourceID)
		}
	}
	selections := schedule.Select(snapshot.Enabled, snapshot.CameraIDs, held)
	wanted := make(map[string][]int64, len(selections))
	for _, sel := range selections {
		wanted[sel.Function] = sel.Wanted
	}
	for _, key := range keys {
		if j := jobs[key]; j != nil {
			ids, known := wanted[key.Function]
			if _, present := slices.BinarySearch(ids, key.ResourceID); !snapshot.Enabled[key.Function] || (known && !present) {
				j.cancel()
			}
		}
	}

	// Select orders functions by scheduler policy and IDs numerically. That
	// is the dispatch order, not a guarantee of hook/repository call order.
	for _, sel := range selections {
		build, ok := r.hooks[sel.Function]
		if !ok && len(sel.Missing) > 0 {
			r.report(fmt.Errorf("cluster runtime has no hooks for %q", sel.Function))
			continue
		}
		camera := r.handoffs != nil && isCamera(sel.Function)
		if camera && ok && len(sel.Wanted) > 0 {
			if err := r.reconcileHandoffs(ctx, sel, jobs); err != nil {
				r.report(fmt.Errorf("cluster runtime %s handoff: %w", sel.Function, err))
				continue
			}
		}
		for _, id := range sel.Missing {
			if ctx.Err() != nil {
				return
			}
			key := worker.Key{Function: sel.Function, ResourceID: id}
			hooks := build()
			jobCtx, stop := context.WithCancel(ctx)
			j := &job{cancel: stop, done: make(chan struct{})}
			jobs[key] = j
			go func() {
				defer close(j.done)
				if camera {
					j.err = r.runCamera(jobCtx, key, hooks, j)
				} else {
					j.err = r.runner.Run(jobCtx, key, hooks)
				}
				if r.fail != nil && jobFailed(j.err) && !canceledBy(ctx, j.err) {
					r.fail(j.err)
				}
			}()
		}
	}
}

func orderedKeys(jobs map[worker.Key]*job) []worker.Key {
	return slices.SortedFunc(maps.Keys(jobs), func(a, b worker.Key) int {
		if byFunction := cmp.Compare(a.Function, b.Function); byFunction != 0 {
			return byFunction
		}
		return cmp.Compare(a.ResourceID, b.ResourceID)
	})
}

func jobFailed(err error) bool {
	// Do not suppress a cleanup error joined with a cancellation.
	return err != nil && err != context.Canceled && err != worker.ErrUnavailable
}

func (r *Runtime) reportJob(key worker.Key, err error) {
	if jobFailed(err) {
		r.report(fmt.Errorf("cluster worker %s/%d: %w", key.Function, key.ResourceID, err))
	}
}

func (r *Runtime) report(err error) {
	if r.cfg.OnError != nil {
		r.cfg.OnError(err)
	}
}
