package motion

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/cluster/runtime"
	"github.com/zerolink-m/zerohome-go/internal/cluster/worker"
	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/motionframes"
	"github.com/zerolink-m/zerohome-go/internal/motion"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Each GOP starts with a keyframe. The first is cached before subscription;
// the others can be delivered separately to pace the decoder's receipt clock.
func syntheticGOPs(t *testing.T, cached, live string) ([]byte, [][]byte) {
	t.Helper()
	if _, err := os.Stat("/usr/bin/ffmpeg"); os.IsNotExist(err) {
		t.Skip(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i",
		"color="+cached+":size=160x90:rate=10:d=6[a];color="+live+":size=160x90:rate=10:d=18[b];[a][b]concat=n=2:v=1:a=0",
		"-c:v", "libx264", "-threads", "1", "-g", "60", "-sc_threshold", "0", "-bf", "0",
		"-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	cmd.Env = []string{}
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var splitter fmp4.Splitter
	gops, err := splitter.Feed(data)
	init, ok := splitter.Init()
	if err != nil || !ok || len(gops) != 4 {
		t.Fatalf("split synthetic stream: init=%v gops=%d err=%v", ok, len(gops), err)
	}
	return init, gops
}

type controlledLease struct {
	repository
	lost chan struct{}
}

func (r *controlledLease) RenewClusterLease(_ context.Context, l store.ClusterLease, ttl int64, _ *bool) (*store.ClusterLease, error) {
	select {
	case <-r.lost:
		return nil, nil
	default:
		l.ExpiresAt = time.Now().Unix() + ttl
		return &l, nil
	}
}

type liveProbe struct {
	t                       *testing.T
	channel                 int
	first, written, pending chan struct{}
	start                   time.Time
	writes                  int
	event                   store.MotionDetection
	writer                  motion.FrameWriter
	stopBeforeWrite         bool
}

func (p *liveProbe) Detect(ctx context.Context, f motion.Frame) ([]motion.Detection, error) {
	if ctx.Err() != nil {
		p.t.Error("detector called after cancellation")
		return nil, ctx.Err()
	}
	if !f.Estimated || f.Width != 640 || f.Height != 360 || len(f.Pixels) != 640*360*3 {
		p.t.Errorf("unexpected frame: %dx%d estimated=%v bytes=%d", f.Width, f.Height, f.Estimated, len(f.Pixels))
		return nil, nil
	}
	if bgr := f.Pixels[:3]; bgr[p.channel] < 240 || bgr[2-p.channel] > 10 {
		p.t.Errorf("cached or wrong generation frame: BGR=%v", bgr)
	}
	if p.start.IsZero() {
		p.start = f.CapturedAt
		close(p.first)
	}
	x := int64(100)
	if f.CapturedAt.Sub(p.start) >= 500*time.Millisecond {
		x = 160
	}
	if p.writes > 0 {
		close(p.pending)
		<-ctx.Done() // simulate a late successful detection at the stop boundary
	}
	return []motion.Detection{{ObjectType: "person", Confidence: .9, Box: motion.Box{X: x, Y: 20, Width: 200, Height: 200}}}, nil
}

func (p *liveProbe) writeFrame(ctx context.Context, id int64, d store.MotionDetection, f motion.Frame) (store.MotionWriteResult, error) {
	lease, ok := worker.CurrentLease(ctx)
	if !ok || id != 7 || lease.ResourceID != id || lease.Generation != 42 {
		p.t.Error("missing live lease at event sink")
	}
	out := store.MotionWriteResult{EventID: 1}
	var err error
	if p.writer != nil {
		if p.stopBeforeWrite {
			close(p.pending)
			<-ctx.Done() // release the matched frame only after the worker stops
		}
		out, err = p.writer(ctx, id, d, f)
		if p.stopBeforeWrite {
			if !errors.Is(err, context.Canceled) || out != (store.MotionWriteResult{}) {
				p.t.Errorf("late write: %+v, %v", out, err)
			}
			return out, err
		}
		if err != nil || out.EventID <= 0 || out.JobID <= 0 {
			p.t.Errorf("photo write: %+v, %v", out, err)
		}
	}
	p.writes++
	p.event = d
	if p.writes == 1 {
		close(p.written)
	}
	return out, err
}

func TestLiveMotionWorker(t *testing.T) {
	runLiveMotionWorker(t, nil, false)
}

func runLiveMotionWorker(t *testing.T, writer motion.FrameWriter, stopBeforeWrite bool) []string {
	t.Helper()
	var colors []string
	hub := ingest.New(0, 0)
	var manager motion.Manager
	for _, tc := range []struct {
		name, cached, live string
		channel            int
		want               error
		releases           int
	}{
		{"cancel", "blue", "red", 2, context.Canceled, 1},
		{"lease_loss", "red", "blue", 0, worker.ErrLeaseLost, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			init, gops := syntheticGOPs(t, tc.cached, tc.live)
			gen := hub.Generation().ID
			feed := func(data []byte) {
				t.Helper()
				if err := hub.Feed(gen, data); err != nil {
					t.Fatal(err)
				}
			}
			feed(init)
			feed(gops[0])
			opened := make(chan struct{}, 1)
			probe := &liveProbe{t: t, channel: tc.channel, writer: writer, stopBeforeWrite: stopBeforeWrite,
				first: make(chan struct{}), written: make(chan struct{}), pending: make(chan struct{})}
			cfg := motion.Config{Detector: probe, WriteFrame: probe.writeFrame, RestartLimit: 1,
				OnFrameError: func(err error) { t.Errorf("frame error: %v", err) },
				LoadPreferences: func(context.Context, int64) ([]motion.Preference, error) {
					return []motion.Preference{{Person: true}}, nil
				},
				OpenFrames: func(ctx context.Context, id int64) (motion.FrameSource, error) {
					s, err := motionframes.Open(ctx, hub, gen)
					if err != nil {
						return nil, err
					}
					select {
					case opened <- struct{}{}:
					case <-ctx.Done():
						s.Close()
						return nil, ctx.Err()
					}
					return s, nil
				},
			}
			factory, err := NewFactory("node", &manager, map[int64]motion.Config{7: cfg})
			if err != nil {
				t.Fatal(err)
			}
			repo := &controlledLease{lost: make(chan struct{})}
			runner, err := worker.New(repo, worker.Config{NodeID: "node", Holder: "live-probe", TTL: 6 * time.Second, RenewInterval: time.Second, StopTimeout: 3 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancelCause(t.Context())
			done := make(chan struct{})
			var result error
			go func() {
				defer close(done)
				result = runner.Run(ctx, worker.Key{Function: "motion", ResourceID: 7}, runtime.TaskHooks(factory, cancel))
			}()
			defer func() {
				cancel(nil)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("worker cleanup timed out")
				}
			}()
			wait := func(stage string, ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-done:
					t.Fatalf("worker exited before %s: %v (%v)", stage, result, context.Cause(ctx))
				case <-time.After(5 * time.Second):
					t.Fatalf("timeout waiting for %s", stage)
				}
			}
			wait("subscription", opened)
			feed(gops[1])
			wait("first detection", probe.first)
			// The tracker requires >=500ms of motion. A decoder burst alone
			// doesn't advance the estimated capture clock by the media duration.
			time.Sleep(650 * time.Millisecond)
			feed(gops[2])
			if !stopBeforeWrite {
				wait("event", probe.written)
				feed(gops[3])
			}
			wait("stop boundary", probe.pending)
			if tc.want == context.Canceled {
				cancel(nil)
			} else {
				close(repo.lost)
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("worker did not join")
			}
			status, ok := manager.Status(7)
			if result != tc.want || repo.releases != tc.releases || !ok || status.Running || status.Err != context.Canceled || hub.Viewers() != 0 {
				t.Fatalf("result=%v releases=%d status=%+v viewers=%d", result, repo.releases, status, hub.Viewers())
			}
			if !stopBeforeWrite && (probe.writes != 1 || probe.event.X != 160 || probe.event.ObjectType != "person") {
				t.Fatalf("writes=%d event=%+v", probe.writes, probe.event)
			}
			if next := hub.Reset(nil); !errors.Is(hub.Feed(gen, gops[3]), ingest.ErrStaleProducer) || next == gen {
				t.Fatal("old generation still accepted")
			}
			colors = append(colors, tc.live)
		})
	}
	return colors
}
