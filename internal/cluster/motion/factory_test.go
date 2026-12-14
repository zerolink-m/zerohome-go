package motion

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	session "github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type repository struct{ renewals, releases int }

func (*repository) TryAcquireClusterLease(_ context.Context, fn string, id int64, node, holder string, ttl int64) (*store.ClusterLease, error) {
	return &store.ClusterLease{Function: fn, ResourceID: id, OwnerNodeID: node, Holder: holder, Generation: 42, ExpiresAt: time.Now().Unix() + ttl}, nil
}

func (r *repository) RenewClusterLease(_ context.Context, l store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	r.renewals++
	if r.renewals == 2 {
		return nil, nil
	}
	l.ExpiresAt = time.Now().Unix() + ttl
	return &l, nil
}

func (r *repository) ReleaseClusterLease(context.Context, store.ClusterLease) (bool, error) {
	r.releases++
	return true, nil
}

type fixture struct {
	frames, opens, closes int
	written               chan store.MotionDetection
	cleanup               chan struct{}
	frameLimit            int
}

func (f *fixture) Next(ctx context.Context) (session.Frame, error) {
	if f.frames == max(2, f.frameLimit) {
		<-ctx.Done()
		return session.Frame{}, ctx.Err()
	}
	f.frames++
	return session.Frame{Width: 640, Height: 640, Pixels: make([]byte, 640*640*3), CapturedAt: time.Unix(int64(f.frames), 0)}, nil
}

func (f *fixture) Close() {
	if f.cleanup != nil {
		<-f.cleanup
	}
	f.closes++
}

func (f *fixture) PersistMotionDetection(ctx context.Context, id int64, d store.MotionDetection) (store.MotionWriteResult, error) {
	l, ok := worker.CurrentLease(ctx)
	if !ok || id != 7 || l.ResourceID != id || l.Generation != 42 {
		return store.MotionWriteResult{}, errors.New("wrong write lease")
	}
	select {
	case f.written <- d:
		return store.MotionWriteResult{EventID: 1}, nil
	case <-ctx.Done():
		return store.MotionWriteResult{}, ctx.Err()
	}
}

func (f *fixture) config(t *testing.T) session.Config {
	detector, err := session.NewYOLODetector(func(context.Context, []float32) (session.YOLOOutput, error) {
		const n = 8400
		data := make([]float32, 84*n)
		data[0], data[n], data[2*n], data[3*n], data[4*n] = float32(200+60*f.frames), 300, 200, 200, .9
		return session.YOLOOutput{Shape: [3]int{1, 84, n}, Data: data}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return session.Config{Detector: detector, Store: f,
		OpenFrames: func(_ context.Context, id int64) (session.FrameSource, error) {
			if id != 7 {
				return nil, errors.New("wrong source")
			}
			f.opens++
			return f, nil
		},
		LoadPreferences: func(_ context.Context, id int64) ([]session.Preference, error) {
			if id != 7 {
				return nil, errors.New("wrong preferences")
			}
			return []session.Preference{{Person: true}}, nil
		},
		OnFrameError: func(err error) { t.Errorf("frame: %v", err) },
	}
}

func launch(t *testing.T, r *repository, factory runtime.Factory) (context.Context, <-chan error) {
	runner, err := worker.New(r, worker.Config{NodeID: "node", TTL: 4 * time.Second, RenewInterval: time.Second, StopTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	t.Cleanup(func() { cancel(nil) })
	done := make(chan error, 1)
	go func() {
		done <- runner.Run(ctx, worker.Key{Function: "motion", ResourceID: 7}, runtime.TaskHooks(factory, cancel))
	}()
	return ctx, done
}

func TestLeaseLossJoinsMotion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fixture{written: make(chan store.MotionDetection, 1), cleanup: make(chan struct{})}
		var manager session.Manager
		configs := map[int64]session.Config{7: f.config(t)}
		factory, err := NewFactory("node", &manager, configs)
		if err != nil {
			t.Fatal(err)
		}
		delete(configs, 7)
		var work context.Context
		var lease store.ClusterLease
		r := &repository{}
		ctx, done := launch(t, r, func(ctx context.Context, l store.ClusterLease) (func(context.Context) error, error) {
			work, lease = ctx, l
			return factory(ctx, l)
		})
		synctest.Wait()
		select {
		case d := <-f.written:
			if d.ObjectType != "person" || d.X != 220 {
				t.Fatalf("event: %+v", d)
			}
		default:
			t.Fatalf("no event: %v", context.Cause(ctx))
		}
		for _, change := range []func(*store.ClusterLease){
			func(l *store.ClusterLease) { l.Function = "ingest" }, func(l *store.ClusterLease) { l.ResourceID++ },
			func(l *store.ClusterLease) { l.OwnerNodeID = "other" }, func(l *store.ClusterLease) { l.Holder = "other" },
			func(l *store.ClusterLease) { l.Generation++ }, func(l *store.ClusterLease) { l.ExpiresAt++ },
		} {
			bad := lease
			change(&bad)
			if _, err := factory(work, bad); err == nil {
				t.Fatalf("accepted %+v", bad)
			}
		}
		if _, err := factory(ctx, lease); !errors.Is(err, worker.ErrFenced) {
			t.Fatalf("unbound: %v", err)
		}
		duplicate, err := factory(work, lease)
		if err != nil {
			t.Fatal(err)
		}
		if err := duplicate(ctx); err == nil {
			t.Fatal("accepted replacement context")
		}
		if err := duplicate(work); !errors.Is(err, session.ErrAlreadyRunning) {
			t.Fatalf("duplicate: %v", err)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		status, _ := manager.Status(7)
		if !status.Stopping || f.opens != 1 || len(done) != 0 {
			t.Fatalf("not joining: %+v opens=%d", status, f.opens)
		}
		close(f.cleanup)
		if err := <-done; !errors.Is(err, worker.ErrLeaseLost) {
			t.Fatalf("loss: %v", err)
		}
		status, _ = manager.Status(7)
		if status.Running || status.Err != context.Canceled || f.closes != 1 || r.releases != 0 || ctx.Err() != nil {
			t.Fatalf("cleanup: %+v closes=%d releases=%d cause=%v", status, f.closes, r.releases, context.Cause(ctx))
		}
	})
}

func TestTerminalFailureFencesNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("source denied")
		cfg := new(fixture).config(t)
		cfg.OpenFrames = func(context.Context, int64) (session.FrameSource, error) { return nil, failure }
		factory, err := NewFactory("node", new(session.Manager), map[int64]session.Config{7: cfg})
		if err != nil {
			t.Fatal(err)
		}
		r := &repository{}
		ctx, done := launch(t, r, factory)
		if err := <-done; !errors.Is(err, failure) || !errors.Is(context.Cause(ctx), failure) || r.releases != 0 {
			t.Fatalf("run=%v cause=%v releases=%d", err, context.Cause(ctx), r.releases)
		}
	})
}

func TestMissingSourceFailsTask(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := new(fixture).config(t)
		cfg.OpenFrames = func(context.Context, int64) (session.FrameSource, error) { return (*fixture)(nil), nil }
		manager := new(session.Manager)
		factory, err := NewFactory("node", manager, map[int64]session.Config{7: cfg})
		if err != nil {
			t.Fatal(err)
		}
		ctx, done := launch(t, new(repository), factory)
		err = <-done
		status, ok := manager.Status(7)
		if !ok || status.Err == nil || !errors.Is(err, status.Err) || !errors.Is(context.Cause(ctx), status.Err) {
			t.Fatalf("run=%v cause=%v status=%+v", err, context.Cause(ctx), status)
		}
	})
}

func TestRejectIncomplete(t *testing.T) {
	cfg := new(fixture).config(t)
	var manager session.Manager
	for _, change := range []func(*session.Config){
		func(c *session.Config) { c.Detector = nil }, func(c *session.Config) { c.Store = nil }, func(c *session.Config) { c.Store = (*fixture)(nil) },
		func(c *session.Config) { c.OpenFrames = nil }, func(c *session.Config) { c.LoadPreferences = nil }, func(c *session.Config) { c.RestartLimit = -1 },
	} {
		bad := cfg
		change(&bad)
		if _, err := NewFactory("node", &manager, map[int64]session.Config{7: cfg, 8: bad}); err == nil {
			t.Fatal("accepted incomplete configuration")
		}
	}
	for _, tc := range []struct {
		node    string
		manager *session.Manager
		id      int64
	}{{" ", &manager, 7}, {"node", nil, 7}, {"node", &manager, 0}} {
		if _, err := NewFactory(tc.node, tc.manager, map[int64]session.Config{tc.id: cfg}); err == nil {
			t.Fatal("accepted invalid binding")
		}
	}
}
