package motionframes

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
	"github.com/zerolink-m/zerohome-go/internal/motion"
)

func openTest(t *testing.T, ctx context.Context, hub *ingest.Hub) *source {
	t.Helper()
	if _, err := os.Stat("/usr/bin/ffmpeg"); os.IsNotExist(err) {
		t.Skip(err)
	}
	frames, err := Open(ctx, hub, hub.Generation().ID)
	if errors.Is(err, procgroup.ErrUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(frames.Close)
	return frames.(*source)
}

func assertStopped(t *testing.T, hub *ingest.Hub, s *source) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatal("source did not stop")
	}
	select {
	case <-s.process.Done():
	default:
		t.Fatal("decoder not reaped")
	}
	if hub.Viewers() != 0 {
		t.Fatal("subscriber left behind")
	}
	s.Close()
}

func TestSyntheticGenerationLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	hub := ingest.New(0, 0)
	s := openTest(t, ctx, hub)
	cmd := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "color=red:size=160x90:rate=10", "-t", "8", "-c:v", "libx264", "-threads", "1", "-g", "10", "-bf", "0", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1")
	cmd.Env = []string{}
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := hub.Feed(0, data); err != nil {
		t.Fatal(err)
	}
	f, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !f.Estimated || f.CapturedAt.Before(start) || f.CapturedAt.After(time.Now()) || f.Width != width || f.Height != height || len(f.Pixels) != width*height*3 {
		t.Fatalf("bad frame: %dx%d, %d bytes, %v", f.Width, f.Height, len(f.Pixels), f.CapturedAt)
	}
	if p := f.Pixels[:3]; p[0] > 10 || p[1] > 10 || p[2] < 240 {
		t.Fatalf("expected red in BGR24, got %v", p)
	}
	for len(s.latest) == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("no second frame queued")
		case <-time.After(time.Millisecond):
		}
	}
	hub.Reset(nil)
	if f, err := s.Next(ctx); !errors.Is(err, motion.ErrSourceUnavailable) || f.Pixels != nil {
		t.Fatalf("stale frame: %d bytes, %v", len(f.Pixels), err)
	}
	assertStopped(t, hub, s)
	if _, err := Open(ctx, hub, 0); !errors.Is(err, motion.ErrSourceUnavailable) || hub.Viewers() != 0 {
		t.Fatal("followed replacement generation", err)
	}
}

func TestIdleShutdown(t *testing.T) {
	for _, reason := range []string{"reset", "parent", "read", "close", "overflow"} {
		t.Run(reason, func(t *testing.T) {
			hub := ingest.New(0, 8)
			parent, stop := context.WithCancel(t.Context())
			defer stop()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := openTest(t, parent, hub)
			result := make(chan error, 1)
			go func() { _, err := s.Next(ctx); result <- err }()
			want := motion.ErrSourceUnavailable
			switch reason {
			case "reset":
				hub.Reset(nil)
			case "parent":
				stop()
				want = context.Canceled
			case "read":
				cancel()
				want = context.Canceled
			case "close":
				go s.Close()
			case "overflow":
				if err := hub.FeedRemote(0, make([]byte, 9), nil); err != nil {
					t.Fatal(err)
				}
			}
			assertStopped(t, hub, s)
			select {
			case err := <-result:
				if !errors.Is(err, want) {
					t.Fatalf("got %v, want %v", err, want)
				}
			case <-time.After(time.Second):
				t.Fatal("Next blocked")
			}
		})
	}
}

func TestLiveSubscriptionSkipsCachedVideo(t *testing.T) {
	hub := ingest.New(0, 0)
	if err := hub.FeedRemote(0, []byte("init"), []byte("cached")); err != nil {
		t.Fatal(err)
	}
	sub, ok := hub.SubscribeLiveGeneration(0)
	if !ok {
		t.Fatal("not subscribed")
	}
	defer sub.Close()
	if err := hub.FeedRemote(0, nil, []byte("live")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, want := range []string{"init", "live"} {
		got, err := sub.Next(ctx)
		if err != nil || string(got) != want {
			t.Fatalf("got %q, %v", got, err)
		}
	}
}
