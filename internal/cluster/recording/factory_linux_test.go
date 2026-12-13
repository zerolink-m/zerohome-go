package recording

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var limits = recorder.Rotation{TargetDuration: time.Second, MaxBytes: recorder.MaxInputBytes, MaxClips: 1}

func setup(t *testing.T) (string, map[int64]*ingest.Hub, store.ClusterLease) {
	t.Helper()
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "42"), 0700); err != nil {
		t.Fatal(err)
	}
	hubs := map[int64]*ingest.Hub{42: ingest.New(0, 0), 43: ingest.New(0, 0)}
	for _, h := range hubs {
		h.Reset(nil)
	}
	return root, hubs, store.ClusterLease{Function: "ingest", ResourceID: 42, OwnerNodeID: "node", Holder: "holder", Generation: 9, ExpiresAt: time.Now().Unix() + 60}
}

func TestLeaseCancellation(t *testing.T) {
	root, hubs, lease := setup(t)
	factory, err := NewFactory("node", root, hubs, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	task, err := factory(ctx, lease)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- task(ctx) }()
	for hubs[42].Viewers() == 0 {
		select {
		case err := <-done:
			t.Fatalf("early exit: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled || hubs[42].Viewers() != 0 {
			t.Fatalf("cancellation did not join: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stop timed out")
	}
}

func TestBinding(t *testing.T) {
	root, hubs, lease := setup(t)
	h := hubs[42]
	if _, err := NewFactory("node", root, map[int64]*ingest.Hub{42: h, 43: h}, limits, time.Second); !errors.Is(err, recorder.ErrBinding) {
		t.Fatal("shared hub", err)
	}
	factory, err := NewFactory("node", root, hubs, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	task, err := factory(ctx, lease)
	if err != nil || h.Viewers() != 0 {
		t.Fatal("factory started work", err)
	}
	for _, change := range []func(*store.ClusterLease){
		func(l *store.ClusterLease) { l.Function = "motion" }, func(l *store.ClusterLease) { l.ResourceID = 44 },
		func(l *store.ClusterLease) { l.OwnerNodeID = "other" }, func(l *store.ClusterLease) { l.Holder = "other"; l.ResourceID++ },
		func(l *store.ClusterLease) { l.Generation = 0 }, func(l *store.ClusterLease) { l.ExpiresAt = time.Now().Unix() },
	} {
		bad := lease
		change(&bad)
		if _, err := factory(ctx, bad); !errors.Is(err, recorder.ErrBinding) {
			t.Fatalf("accepted %+v: %v", bad, err)
		}
	}
	if err := task(t.Context()); !errors.Is(err, recorder.ErrBinding) {
		t.Fatal("context substitution", err)
	}
	h.Reset(nil)
	if err := task(ctx); !errors.Is(err, ingest.ErrStaleProducer) {
		t.Fatal("generation substitution", err)
	}
	cancel()
	if err := task(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestComposition(t *testing.T) {
	root, hubs, lease := setup(t)
	h, other := hubs[42], hubs[43]
	enabled := map[int64]bool{42: true}
	primaryErr := errors.New("relay failed")
	primary := func(ctx context.Context, got store.ClusterLease, hub *ingest.Hub) error {
		if got != lease || hub != h || h.Viewers() != 1 || other.Viewers() != 0 {
			t.Errorf("wrong binding: %+v, viewers %d/%d", got, h.Viewers(), other.Viewers())
		}
		return primaryErr
	}
	factory, err := WithRecording(primary, "node", root, hubs, enabled, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	hubs[42], enabled[42] = other, false
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		lease.Generation++
		if i == 2 {
			h.Reset(nil)
		}
		task, err := factory(ctx, lease)
		if err != nil {
			t.Fatal(err)
		}
		want := primaryErr
		if i == 1 {
			want = ingest.ErrStaleProducer
		}
		if err := task(ctx); !errors.Is(err, want) || h.Viewers() != 0 || ctx.Err() != nil {
			t.Fatalf("attempt %d: %v", i, err)
		}
	}
}

func TestDisabledCameraOnlyRunsPrimary(t *testing.T) {
	root, hubs, lease := setup(t)
	lease.ResourceID = 43 // no recording directory
	called := false
	primary := func(ctx context.Context, got store.ClusterLease, h *ingest.Hub) error {
		called = true
		if h != hubs[43] || got != lease || h.Viewers() != 0 {
			t.Fatal("disabled camera binding")
		}
		return nil
	}
	factory, err := WithRecording(primary, "node", root, hubs, map[int64]bool{42: true}, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	task, err := factory(t.Context(), lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := task(t.Context()); err != nil || !called {
		t.Fatal(err)
	}
}

func TestRecorderFailureJoinsPrimaryBeforeRestart(t *testing.T) {
	root, hubs, lease := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stopping, release := make(chan struct{}), make(chan struct{})
	cleanup := errors.New("relay cleanup")
	primary := func(shared context.Context, _ store.ClusterLease, h *ingest.Hub) error {
		if err := h.FeedRemote(h.Generation().ID, []byte("invalid"), []byte("fragment")); err != nil {
			return err
		}
		<-shared.Done()
		close(stopping)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return errors.Join(shared.Err(), cleanup)
	}
	factory, err := WithRecording(primary, "node", root, hubs, map[int64]bool{42: true}, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	task, err := factory(ctx, lease)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- task(ctx) }()
	select {
	case <-stopping:
	case <-ctx.Done():
		t.Fatal("primary not canceled")
	}
	hubs[42].Reset(nil)
	lease.Generation++
	next, err := factory(ctx, lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := next(ctx); !errors.Is(err, recorder.ErrBusy) {
		t.Fatal("overlapping restart", err)
	}
	close(release)
	if err := <-done; !errors.Is(err, recorder.ErrInput) || !errors.Is(err, cleanup) {
		t.Fatal("missing errors", err)
	}
}

type stalledRun struct{}

func (stalledRun) Done() <-chan struct{}          { return nil }
func (stalledRun) Stop(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
func (stalledRun) Result() ([]string, error)      { panic("unconfirmed stop must not block on Result") }

func TestStopDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := wait(ctx, stalledRun{}, time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestFactoryFFmpeg(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1")
	}
	root, hubs, lease := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	media, err := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x72:rate=10", "-t", "2", "-c:v", "libx264", "-threads:v", "1", "-g", "10", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1").Output()
	if err != nil {
		t.Fatal(err)
	}
	primary := func(shared context.Context, _ store.ClusterLease, h *ingest.Hub) error {
		if err := h.Feed(h.Generation().ID, media); err != nil {
			return err
		}
		<-shared.Done()
		return shared.Err()
	}
	factory, err := WithRecording(primary, "node", root, hubs, map[int64]bool{42: true}, limits, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	task, err := factory(ctx, lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := task(ctx); err != nil || ctx.Err() != nil {
		t.Fatalf("record: %v, context %v", err, ctx.Err())
	}
	paths, err := filepath.Glob(filepath.Join(root, "42", "*.mp4"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("clips: %v %v", paths, err)
	}
	if err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file", "-f", "mov", "-show_streams", paths[0]).Run(); err != nil {
		t.Fatal(err)
	}
}
