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
	seen                    bool
	writes                  int
	event                   store.MotionDetection
	writer                  motion.FrameWriter
	stopBeforeWrite         bool
}

func (p *liveProbe) infer(ctx context.Context, rgb []float32) (motion.YOLOOutput, error) {
	const plane, center, n = 640 * 640, 320*640 + 320, 8400
	if len(rgb) != 3*plane || rgb[(2-p.channel)*plane+center] < .94 || rgb[p.channel*plane+center] > .04 {
		p.t.Error("unexpected RGB tensor or cached frame")
	}
	cx := float32(260)
	if !p.seen {
		p.seen = true
		cx = 200
		close(p.first)
	}
	if p.writes > 0 {
		close(p.pending)
		<-ctx.Done() // simulate a late successful inference at the stop boundary
	}
	class := 0 // person for the photo integration tests
	if p.writer == nil {
		class = 2 // car
	}
	data := make([]float32, 84*n)
	// The 360-line frame has 140 lines of letterbox padding on each side.
	data[0], data[n], data[2*n], data[3*n], data[(4+class)*n] = cx, 260, 200, 200, .9
	return motion.YOLOOutput{Shape: [3]int{1, 84, n}, Data: data}, nil
}

func (p *liveProbe) writeFrame(ctx context.Context, id int64, d store.MotionDetection, f motion.Frame) (store.MotionWriteResult, error) {
	if !f.Estimated || f.Width != 640 || f.Height != 360 || len(f.Pixels) != 640*360*3 || f.Pixels[p.channel] < 240 || f.Pixels[2-p.channel] > 10 {
		p.t.Error("unexpected matched BGR frame")
	}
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

func TestLiveFactoryPinnedSource(t *testing.T) {
	hub := ingest.New(0, 0)
	sources := map[int64]PinnedSource{7: {Hub: hub, Generation: 0}}
	var manager motion.Manager
	cfg := LiveConfig{
		Engine: func(context.Context, []float32) (motion.YOLOOutput, error) {
			t.Error("unexpected inference")
			return motion.YOLOOutput{}, nil
		},
		LoadPreferences: func(context.Context, int64) ([]motion.Preference, error) {
			return []motion.Preference{{Person: true}}, nil
		},
		WriteFrame: func(context.Context, int64, store.MotionDetection, motion.Frame) (store.MotionWriteResult, error) {
			t.Error("unexpected write")
			return store.MotionWriteResult{}, nil
		},
		RestartLimit: 1,
	}
	for _, invalidate := range []func(*LiveConfig){
		func(c *LiveConfig) { c.Engine = nil }, func(c *LiveConfig) { c.LoadPreferences = nil }, func(c *LiveConfig) { c.WriteFrame = nil },
	} {
		bad := cfg
		invalidate(&bad)
		if _, err := NewLiveFactory("node", &manager, sources, bad); err == nil {
			t.Fatal("accepted missing dependency")
		}
	}
	factory, err := NewLiveFactory("node", &manager, sources, cfg)
	if err != nil || hub.Viewers() != 0 {
		t.Fatalf("construction: %v viewers=%d", err, hub.Viewers())
	}
	gen := hub.Reset(nil)
	sources[7] = PinnedSource{Hub: hub, Generation: gen}
	init, gops := syntheticGOPs(t, "red", "blue")
	for _, data := range [][]byte{init, gops[0]} {
		if err := hub.Feed(gen, data); err != nil {
			t.Fatal(err)
		}
	}
	_, done := launch(t, new(repository), factory)
	if err := <-done; !errors.Is(err, motion.ErrSourceExhausted) || !errors.Is(err, motion.ErrSourceUnavailable) || hub.Viewers() != 0 {
		t.Fatalf("stale binding: %v viewers=%d", err, hub.Viewers())
	}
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
			probe := &liveProbe{t: t, channel: tc.channel, writer: writer, stopBeforeWrite: stopBeforeWrite,
				first: make(chan struct{}), written: make(chan struct{}), pending: make(chan struct{})}
			cfg := LiveConfig{Engine: probe.infer, WriteFrame: probe.writeFrame, RestartLimit: 1,
				OnFrameError: func(err error) { t.Errorf("frame error: %v", err) },
				LoadPreferences: func(ctx context.Context, id int64) ([]motion.Preference, error) {
					if lease, ok := worker.CurrentLease(ctx); !ok || id != 7 || lease.ResourceID != id {
						return nil, worker.ErrFenced
					}
					return []motion.Preference{{Person: true, Car: true, PlateOCR: tc.live == "red"}}, nil
				},
			}
			wantType, wantPlate := "person", ""
			if writer == nil {
				wantType = "car"
				if tc.live == "red" {
					wantPlate = "TEST123"
				}
				cfg.ReadPlate = func(ctx context.Context, f motion.Frame, box motion.Box) (string, error) {
					if ctx.Err() != nil || wantPlate == "" || !f.Estimated || box != (motion.Box{X: 160, Y: 20, Width: 200, Height: 200}) {
						t.Errorf("unexpected OCR call: %+v", box)
					}
					return "TEST123", nil
				}
			}
			sources := map[int64]PinnedSource{7: {Hub: hub, Generation: gen}}
			factory, err := NewLiveFactory("node", &manager, sources, cfg)
			delete(sources, 7)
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
			deadline := time.After(5 * time.Second)
			for hub.Viewers() == 0 {
				select {
				case <-done:
					t.Fatalf("worker exited before subscription: %v", result)
				case <-deadline:
					t.Fatal("subscription timeout")
				case <-time.After(time.Millisecond):
				}
			}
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
			if !stopBeforeWrite && (probe.writes != 1 || probe.event.X != 160 || probe.event.ObjectType != wantType || probe.event.LicensePlate != wantPlate) {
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
