package recorder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func testLease() store.ClusterLease {
	return store.ClusterLease{Function: "ingest", ResourceID: 42, OwnerNodeID: "node", Holder: "process", Generation: 9, ExpiresAt: time.Now().Unix() + 60}
}

func testWorker(t *testing.T, root string, hub *ingest.Hub) *CameraWorker {
	t.Helper()
	w, err := NewCameraWorker(root, 42, "node", "process", hub, Rotation{TargetDuration: time.Second, MaxBytes: MaxInputBytes, MaxClips: 2})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestCameraWorkerBinding(t *testing.T) {
	root, dir := scratch(t)
	h := ingest.New(0, 0)
	gen := h.Reset(nil)
	limits := Rotation{TargetDuration: time.Second, MaxBytes: 1024, MaxClips: 2}
	if _, err := NewCameraWorker("relative", 42, "node", "process", h, limits); !errors.Is(err, ErrDestination) {
		t.Fatal(err)
	}
	limits.TargetDuration, limits.TargetFragments = 0, 1
	if _, err := NewCameraWorker(root, 42, "node", "process", h, limits); !errors.Is(err, ErrInput) {
		t.Fatal(err)
	}
	w := testWorker(t, root, h)
	for _, change := range []func(*store.ClusterLease){
		func(l *store.ClusterLease) { l.Function = "motion" }, func(l *store.ClusterLease) { l.ResourceID++ },
		func(l *store.ClusterLease) { l.OwnerNodeID = "Node" }, func(l *store.ClusterLease) { l.Holder = "other" },
		func(l *store.ClusterLease) { l.Generation = 0 }, func(l *store.ClusterLease) { l.ExpiresAt = time.Now().Unix() },
	} {
		l := testLease()
		change(&l)
		if _, err := w.Start(t.Context(), l, gen); !errors.Is(err, ErrBinding) {
			t.Fatalf("lease %+v: %v", l, err)
		}
	}
	if _, err := w.Start(context.Background(), testLease(), gen); !errors.Is(err, ErrBinding) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.Start(ctx, testLease(), gen); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := w.Start(t.Context(), testLease(), gen+1); !errors.Is(err, ingest.ErrStaleProducer) {
		t.Fatal(err)
	}
	if h.Viewers() != 0 {
		t.Fatal("invalid start subscribed")
	}
	assertEmpty(t, dir)
}

func TestCameraWorkerRestart(t *testing.T) {
	root, dir := scratch(t)
	h := ingest.New(0, 0)
	gen := h.Reset(nil)
	w := testWorker(t, root, h)
	lease := testLease()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r, err := w.Start(ctx, lease, gen)
	if err != nil || h.Viewers() != 1 {
		t.Fatalf("start: %v", err)
	}
	if err := h.FeedRemote(gen, timedInit(1000), timedFragment(0, false)); err != nil {
		t.Fatal(err)
	}
	next := h.Reset(nil)
	select {
	case <-r.Done():
	case <-ctx.Done():
		t.Fatal("reset failed to stop")
	}
	if ids, err := r.Result(); err == nil || len(ids) != 0 {
		t.Fatalf("stale result: %v %v", ids, err)
	}
	if _, err := w.Start(ctx, lease, next); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Start(t.Context(), lease, next); !errors.Is(err, ErrBinding) {
		t.Fatal("substituted lease context", err)
	}
	r2, err := w.Start(ctx, lease, next)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(ctx); err != nil || h.Viewers() != 1 {
		t.Fatal("late stop affected successor", err)
	}
	if err := r2.Stop(ctx); err != nil || h.Viewers() != 0 {
		t.Fatal("stop", err)
	}
	if _, err := w.Start(ctx, lease, next); !errors.Is(err, ingest.ErrStaleProducer) {
		t.Fatal("replay allowed", err)
	}
	assertEmpty(t, dir)
}

const syntheticRemux = `#!/bin/sh
printf '\000\000\000\020ftyp12345678\000\000\000\011mdatx\000\000\000\011moovx'
`

func TestPublicationGuardRejectsCompletedRemux(t *testing.T) {
	root, dir := scratch(t)
	program := filepath.Join(t.TempDir(), "ffmpeg")
	if err := os.WriteFile(program, []byte(syntheticRemux), 0700); err != nil {
		t.Fatal(err)
	}
	id, err := recordGuarded(t.Context(), root, 42, framingFixture(), program, 3*time.Second, func(context.Context, func() error) error {
		assertEmpty(t, dir)
		return ingest.ErrStaleProducer
	})
	if id != "" || !errors.Is(err, ingest.ErrStaleProducer) {
		t.Fatalf("guarded publication: %q, %v", id, err)
	}
	assertEmpty(t, dir)
}

func TestCameraWorkerFencesRemux(t *testing.T) {
	for _, action := range []string{"lease loss", "reset", "stop"} {
		t.Run(action, func(t *testing.T) {
			root, dir := scratch(t)
			bin := t.TempDir()
			script := syntheticRemux + `: > "${0%/*}/ready"
while :; do :; done
`
			if err := os.WriteFile(filepath.Join(bin, "ffmpeg"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin)
			h := ingest.New(0, 0)
			gen := h.Reset(nil)
			w := testWorker(t, root, h)
			ctx, timeout := context.WithTimeout(t.Context(), 4*time.Second)
			defer timeout()
			leaseCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			lease := testLease()
			r, err := w.Start(leaseCtx, lease, gen)
			if err != nil {
				t.Fatal(err)
			}
			for _, stamp := range []uint64{0, 500, 1000} {
				if err := h.FeedRemote(gen, timedInit(1000), timedFragment(stamp, false)); err != nil {
					t.Fatal(err)
				}
			}
			for {
				if _, err := os.Stat(filepath.Join(bin, "ready")); err == nil {
					break
				}
				select {
				case <-r.Done():
					_, err := r.Result()
					t.Fatal("early exit", err)
				case <-ctx.Done():
					t.Fatal("no remux")
				case <-time.After(5 * time.Millisecond):
				}
			}
			switch action {
			case "lease loss":
				cancel()
			case "reset":
				h.Reset(nil)
			case "stop":
				if err := r.Stop(ctx); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-r.Done():
			case <-ctx.Done():
				t.Fatal("remux not canceled")
			}
			if err := r.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if ids, err := r.Result(); err == nil || len(ids) != 0 || h.Viewers() != 0 {
				t.Fatalf("result %v %v", ids, err)
			}
			assertEmpty(t, dir)
		})
	}
}
