package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
)

func TestRTSPProcessArgs(t *testing.T) {
	source, err := RTSPSource("2001:db8::1", 8554, "/live?channel=1&mode=main", "test-user", "p@ss /?#")
	if err != nil {
		t.Fatal("could not build RTSP fixture")
	}
	argv, err := rtspProcessArgs(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{
		{"-i", source}, {"-rtsp_transport", "tcp"}, {"-timeout", "10000000"},
		{"-map", "0:v:0"}, {"-map", "0:a:0?"}, {"-c:v", "copy"}, {"-c:a", "aac"},
		{"-movflags", "frag_keyframe+empty_moov+default_base_moof"}, {"-frag_size", strconv.Itoa(fmp4.MuxFragmentBytes)},
	} {
		found := false
		for i := 1; i < len(argv)-1; i++ {
			if argv[i] == pair[0] && argv[i+1] == pair[1] {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("unexpected or missing %s", pair[0])
		}
	}
	if argv[0] != "ffmpeg" || argv[len(argv)-1] != "pipe:1" {
		t.Fatal("unexpected command endpoints")
	}
}

func TestRTSPProcessArgsRejectInvalidInput(t *testing.T) {
	for _, source := range []string{
		"", "-f", "file:///dev/null", "http://example.invalid/", "rtsp:camera",
		"rtsp:///live", "rtsp://:554/live", "rtsp://host:/live", "rtsp://host:65536/live", "rtsp://[not-ip]/live",
		"rtsp://user:secret%zz@host/live", "rtsp://host/live?pass=%zz", "rtsp://host/live#frag",
		"rtsp://host/a b", "rtsp://host/a\nb", "rtsp://host/a\\b",
	} {
		if _, err := rtspProcessArgs(source); err != ErrInvalidRTSPURL {
			t.Fatalf("expected a redacted RTSP validation error, got %v", err)
		}
	}
}

func TestRunRTSPGenerationClosesPresubscribedViewerOnEarlyError(t *testing.T) {
	for _, tc := range []struct {
		name, url string
		want      error
	}{
		{"invalid URL", "file:///dev/null", ErrInvalidRTSPURL},
		{"canceled", "rtsp://example.invalid/live", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub := New(0, 0)
			generation := hub.Reset(nil)
			sub := hub.Subscribe(false)
			defer sub.Close()
			ctx, cancel := context.WithCancel(t.Context())
			cancel() // No FFmpeg invocation or network access.
			if err := RunRTSPGeneration(ctx, hub, generation, tc.url); err != tc.want {
				t.Fatalf("expected early error %v, got %v", tc.want, err)
			}
			ctx, stop := context.WithTimeout(t.Context(), time.Second)
			defer stop()
			if _, err := sub.Next(ctx); err != tc.want {
				t.Fatalf("expected subscriber error %v, got %v", tc.want, err)
			}
		})
	}
}

func TestProcessRejectsStaleGenerationBeforeSpawn(t *testing.T) {
	hub := New(0, 0)
	stale := hub.Reset(nil)
	current := hub.Reset(nil)
	if err := runProcessGeneration(t.Context(), hub, stale, []string{"missing-binary"}, time.Second); err != ErrStaleProducer {
		t.Fatalf("stale producer not rejected before start: %v", err)
	}
	if err := hub.Feed(current, mediaBox("ftyp", nil)); err != nil {
		t.Fatalf("stale run reset current generation: %v", err)
	}
}

func TestProcessStartAndExitErrorsAreRedacted(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := New(0, 0)
	if err := runProcess(ctx, hub, []string{filepath.Join(t.TempDir(), "secret-missing-binary")}, time.Second); err != ErrProcessStart {
		t.Fatalf("expected sanitized start failure, got %v", err)
	}
	err := runProcess(ctx, hub, processHelperArgs("exit"), time.Second)
	if !errors.Is(err, ErrProcessExit) || err.Error() != "media process exited unsuccessfully (code 23)" {
		t.Fatalf("unexpected exit failure: %v", err)
	}
}

func TestProcessCancellationReapsChild(t *testing.T) {
	t.Setenv(processGroupEnv, "") // Exercise the backwards-compatible direct-child path.
	for _, mode := range []string{"term", "ignore"} {
		t.Run(mode, func(t *testing.T) {
			hub := New(0, 0)
			grace := 500 * time.Millisecond
			if mode == "term" {
				// Longer than waitProcessResult's deadline, so passing proves
				// the child exited gracefully rather than being force-killed.
				grace = 6 * time.Second
			}
			// The child publishes its PID in a media fragment after installing
			// its signal handler. This also proves init and fragments reach Hub.
			result, cancel := startTestProcess(t, hub, processHelperArgs(mode), grace)
			sub := waitProcessReplay(t, hub, result)
			defer sub.Close()
			media := nextProcessSegment(t, sub)
			pid, err := strconv.Atoi(string(media[16:])) // moof + mdat headers
			if err != nil || pid <= 0 {
				t.Fatal("expected child PID in fragment")
			}
			cancel()
			if err := waitProcessResult(t, result); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation, got %v", err)
			}
			if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("child still present after Wait: %v", err)
			}
			if mode == "term" {
				if got := nextProcessSegment(t, sub); !bytes.Equal(got, processTestFragment("terminated")) {
					t.Fatal("child did not flush its final fragment on SIGTERM")
				}
			}
			if _, err := sub.Next(t.Context()); !errors.Is(err, context.Canceled) {
				t.Fatalf("wrong subscriber end reason: %v", err)
			}
			if hub.Viewers() != 0 {
				t.Fatal("source termination did not reset the Hub")
			}
		})
	}
}

func TestProcessOutputTimeouts(t *testing.T) {
	for _, tc := range []struct {
		mode         string
		want         error
		readInit     bool
		readPID      bool
		processGroup bool
	}{
		{mode: "silent", want: ErrProcessFirstOutput},
		{mode: "drip", want: ErrProcessFirstOutput, readInit: true},
		{mode: "ignore", want: ErrProcessStalled, readInit: true, readPID: true},
		{mode: "group-cancel", want: ErrProcessStalled, readInit: true, readPID: true, processGroup: true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			if tc.processGroup && !processGroupSupported(t) {
				t.Skip("pidfd group signaling unavailable")
			}
			hub := New(0, 0)
			generation := hub.Reset(nil)
			sub := hub.Subscribe(false)
			defer sub.Close()
			result, _ := startTestProcessRun(t, func(ctx context.Context) error {
				return runProcessGenerationWithTimeout(ctx, hub, generation, processHelperArgs(tc.mode), 150*time.Millisecond, tc.processGroup, time.Second)
			})
			if tc.readInit {
				if got := nextProcessSegment(t, sub); !bytes.Equal(got, mediaBox("ftyp", nil)) {
					t.Fatalf("expected init, got %q", got)
				}
			}
			var pid int
			if tc.readPID {
				media := nextProcessSegment(t, sub)
				if len(media) <= 16 {
					t.Fatal("short child PID fragment")
				}
				var err error
				pid, err = strconv.Atoi(string(media[16:])) // moof + mdat headers
				if err != nil || pid <= 1 {
					t.Fatal("expected child PID in fragment")
				}
			}
			if err := waitProcessResult(t, result); !errors.Is(err, tc.want) {
				t.Fatalf("runner error = %v, want %v", err, tc.want)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, err := sub.Next(ctx); !errors.Is(err, tc.want) {
				t.Fatalf("subscriber error = %v, want %v", err, tc.want)
			}
			if tc.processGroup {
				waitProcessDeath(t, pid) // Check the descendant rather than the leader.
			} else if tc.readPID {
				if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
					t.Fatalf("child still present after timeout and Wait: %v", err)
				}
			}
		})
	}
}

func TestProcessOutputProgressRenewsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = processOutputTimeout
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		hub := New(0, 0)
		output := newProcessOutput(ctx, cancel, hub, hub.Reset(nil), limit)
		defer output.stopTimer()
		_, _ = output.Write(mediaBox("ftyp", nil))
		for range 3 {
			time.Sleep(limit - time.Second)
			synctest.Wait()
			if err := ctx.Err(); err != nil {
				t.Fatalf("timed out while making progress: %v", context.Cause(ctx))
			}
			_, _ = output.Write(processTestFragment("frame"))
		}
		// Check both sides of the latest deadline; no earlier timer can win.
		time.Sleep(limit - time.Second)
		synctest.Wait()
		if err := ctx.Err(); err != nil {
			t.Fatalf("timed out before the last fragment's deadline: %v", context.Cause(ctx))
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if err := context.Cause(ctx); !errors.Is(err, ErrProcessStalled) {
			t.Fatalf("watchdog cause = %v, want %v", err, ErrProcessStalled)
		}
	})
}

func TestProcessGroupCleanup(t *testing.T) {
	if !processGroupSupported(t) {
		t.Skip("pidfd group signaling unavailable")
	}
	t.Setenv(processGroupEnv, "1")
	// Let the helper leader really exit before escalation under -race.
	t.Setenv("GORACE", os.Getenv("GORACE")+" atexit_sleep_ms=0")
	for _, mode := range []string{"group-cancel", "group-exit"} {
		t.Run(mode, func(t *testing.T) {
			hub := New(0, 0)
			generation := hub.Reset(nil)
			sub := hub.Subscribe(false)
			defer sub.Close()
			const grace = 500 * time.Millisecond
			result, cancel := startTestProcessRun(t, func(ctx context.Context) error {
				return runProcessGeneration(ctx, hub, generation, processHelperArgs(mode), grace)
			})
			_ = nextProcessSegment(t, sub) // init before the PID fragment
			media := nextProcessSegment(t, sub)
			if len(media) <= 16 {
				t.Fatal("expected descendant PID in fragment")
			}
			pid, err := strconv.Atoi(string(media[16:]))
			if err != nil || pid <= 1 {
				t.Fatal("expected descendant PID in fragment")
			}

			var wantRunErr error
			wantViewerErr := io.EOF
			beforeCancel := time.Now()
			if mode == "group-cancel" {
				cancel()
				wantRunErr, wantViewerErr = context.Canceled, context.Canceled
			}
			if err := waitProcessResult(t, result); !errors.Is(err, wantRunErr) {
				t.Fatalf("runner with inherited stdout = %v, want %v", err, wantRunErr)
			}
			if mode == "group-cancel" {
				if time.Since(beforeCancel) < grace {
					t.Fatal("runner returned before the group's TERM grace elapsed")
				}
				// These may arrive in either order; both fit in atomic pipe writes.
				first, second := nextProcessSegment(t, sub), nextProcessSegment(t, sub)
				leader, descendant := processTestFragment("leader got TERM"), processTestFragment("descendant got TERM")
				if !(bytes.Equal(first, leader) && bytes.Equal(second, descendant) ||
					bytes.Equal(first, descendant) && bytes.Equal(second, leader)) {
					t.Fatal("SIGTERM did not reach both leader and descendant")
				}
			}
			if _, err := sub.Next(t.Context()); !errors.Is(err, wantViewerErr) {
				t.Fatalf("subscriber end = %v, want %v", err, wantViewerErr)
			}
			waitProcessDeath(t, pid)
		})
	}
}

func TestProcessGroupUnsupportedFailsClosed(t *testing.T) {
	if processGroupSupported(t) {
		t.Skip("pidfd group signaling available")
	}
	t.Setenv(processGroupEnv, "1")
	hub := New(0, 0)
	generation := hub.Reset(nil)
	sub := hub.Subscribe(false)
	defer sub.Close()
	// An unexpected direct-child fallback would launch the helper and expose
	// its exit status instead of returning the sanitized startup error.
	if err := runProcessGeneration(t.Context(), hub, generation, processHelperArgs("exit"), time.Second); err != ErrProcessStart {
		t.Fatalf("unsupported group startup = %v, want %v", err, ErrProcessStart)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := sub.Next(ctx); err != ErrProcessStart {
		t.Fatalf("subscriber end = %v, want %v", err, ErrProcessStart)
	}
}

func processGroupSupported(t *testing.T) bool {
	t.Helper()
	// The capability check precedes exec; a guaranteed nonexistent binary
	// probes support without starting a process or hiding other probe errors.
	_, err := procgroup.Start(t.Context(), procgroup.Options{}, filepath.Join(t.TempDir(), "missing"))
	if errors.Is(err, procgroup.ErrUnsupported) {
		return false
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected result from procgroup capability probe: %v", err)
	}
	return true
}

func waitProcessDeath(t *testing.T, pid int) {
	t.Helper()
	// The runner reaps the leader, not this orphan. Depending on when PID 1
	// reaps it, a killed descendant is either a zombie or gone. In particular,
	// WaitDelay closing the exec pipe is not enough for this assertion.
	path := filepath.Join("/proc", strconv.Itoa(pid), "status")
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		status, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) ||
			bytes.Contains(status, []byte("\nState:\tZ")) || bytes.Contains(status, []byte("\nState:\tX")) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("descendant still running after expected group SIGKILL")
}

func TestProcessDoesNotResetReplacementGeneration(t *testing.T) {
	hub := New(0, 0)
	result, cancel := startTestProcess(t, hub, processHelperArgs("term"), time.Second)
	sub := waitProcessReplay(t, hub, result)
	defer sub.Close()
	_ = nextProcessSegment(t, sub)

	generation := hub.Reset(nil)
	cancel() // The obsolete producer attempts to flush more media on SIGTERM.
	if err := waitProcessResult(t, result); !errors.Is(err, ErrStaleProducer) {
		t.Fatalf("expected obsolete generation from final child output, got %v", err)
	}
	if err := hub.Feed(generation, mediaBox("ftyp", nil)); err != nil {
		t.Fatalf("old producer invalidated its replacement: %v", err)
	}
}

func TestProcessFramingFailureStopsChild(t *testing.T) {
	hub := New(0, 0)
	result, _ := startTestProcess(t, hub, processHelperArgs("oversized"), 100*time.Millisecond)
	if err := waitProcessResult(t, result); !errors.Is(err, fmp4.ErrFragmentTooLarge) {
		t.Fatalf("expected splitter error, got %v", err)
	}
}

// A real local FFmpeg process, with generated input. MPEG-4 is the fallback to
// avoid needing an optional external H.264 encoder (like libx264) in the build.
func TestProcessFFmpegSynthetic(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg")
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Fatal("FFmpeg fixture requires ffmpeg in PATH")
	}
	report := filepath.Join(t.TempDir(), "ffmpeg.log")
	t.Setenv("FFREPORT", "file="+report)
	hub := New(0, 0)
	generation := hub.Reset(nil)
	sub := hub.Subscribe(false) // The runner must preserve this subscription at launch.
	defer sub.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- runProcessGeneration(ctx, hub, generation, []string{
			ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
			"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=8", "-t", "2",
			"-an", "-threads", "1", "-c:v", "mpeg4", "-g", "4",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1",
		}, time.Second)
		close(result)
	}()
	t.Cleanup(func() {
		cancel()
		_ = waitProcessResult(t, result)
	})
	if init := nextProcessSegment(t, sub); len(init) < 8 || string(init[4:8]) != "ftyp" {
		t.Fatal("presubscribed viewer did not receive initialization first")
	}
	fragments := 0
	for {
		segment, err := sub.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(segment) >= 16 && string(segment[4:8]) == "moof" {
			end := int(binary.BigEndian.Uint32(segment[:4]))
			if end < 8 || end > len(segment)-8 || string(segment[end+4:end+8]) != "mdat" ||
				int(binary.BigEndian.Uint32(segment[end:])) != len(segment)-end {
				t.Fatal("moof not followed by a complete mdat")
			}
			fragments++
		}
	}
	if err := waitProcessResult(t, result); err != nil || fragments < 2 {
		t.Fatalf("synthetic run returned %v with %d fragments", err, fragments)
	}
	if _, err := os.Stat(report); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("inherited FFREPORT was not suppressed")
	}
}

func startTestProcess(t *testing.T, hub *Hub, argv []string, grace time.Duration) (<-chan error, context.CancelFunc) {
	t.Helper()
	return startTestProcessRun(t, func(ctx context.Context) error {
		return runProcess(ctx, hub, argv, grace)
	})
}

func startTestProcessRun(t *testing.T, run func(context.Context) error) (<-chan error, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	result := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		result <- run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("process runner did not return after cancellation")
		}
	})
	return result, cancel
}

func waitProcessReplay(t *testing.T, hub *Hub, result <-chan error) *Subscription {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-result:
			t.Fatalf("process ended before replay was available: %v", err)
		case <-deadline.C:
			t.Fatal("timed out waiting for replay")
		case <-tick.C:
			hub.mu.Lock()
			ready := hub.init != nil && len(hub.gop) > 0
			hub.mu.Unlock()
			if ready {
				sub := hub.Subscribe(true)
				init := nextProcessSegment(t, sub)
				if len(init) < 8 || string(init[4:8]) != "ftyp" {
					t.Fatal("subscriber did not receive initialization first")
				}
				return sub
			}
		}
	}
}

func nextProcessSegment(t *testing.T, sub *Subscription) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	data, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func waitProcessResult(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(4 * time.Second):
		t.Fatal("process runner did not return within the shutdown budget")
		return nil
	}
}

func processHelperArgs(mode string) []string {
	return []string{os.Args[0], "-test.run=^TestProcessHelper$", "--", mode}
}

func processTestFragment(payload string) []byte {
	return append(mediaBox("moof", nil), mediaBox("mdat", []byte(payload))...)
}

func TestProcessHelper(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--" {
		return
	}
	mode := os.Args[len(os.Args)-1]
	switch mode {
	case "group-cancel", "group-exit":
		time.AfterFunc(8*time.Second, func() { os.Exit(100) })
		term := make(chan os.Signal, 1)
		signal.Notify(term, syscall.SIGTERM)
		ready, descendantReady, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer ready.Close()
		argv := processHelperArgs("group-descendant")
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Stdout = os.Stdout // Keep os/exec's write end open past leader exit.
		cmd.ExtraFiles = []*os.File{descendantReady}
		startErr := cmd.Start()
		_ = descendantReady.Close()
		if startErr != nil {
			t.Fatal(startErr)
		}
		if _, err := io.ReadFull(ready, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if mode == "group-cancel" {
			<-term
			_, _ = os.Stdout.Write(processTestFragment("leader got TERM"))
		}
		os.Exit(0)
	case "group-descendant":
		time.AfterFunc(8*time.Second, func() { os.Exit(100) })
		term := make(chan os.Signal, 1)
		signal.Notify(term, syscall.SIGTERM)
		_, _ = os.Stdout.Write(mediaBox("ftyp", nil))
		_, _ = os.Stdout.Write(processTestFragment(strconv.Itoa(os.Getpid())))
		ready := os.NewFile(3, "descendant-ready")
		_, _ = ready.Write([]byte{1})
		_ = ready.Close()
		<-term
		_, _ = os.Stdout.Write(processTestFragment("descendant got TERM"))
		select {} // Keep stdout open until SIGKILL (or the fixture's safety timeout).
	case "silent", "drip":
		time.AfterFunc(8*time.Second, func() { os.Exit(100) })
		signal.Ignore(syscall.SIGTERM)
		if mode == "silent" {
			select {}
		}
		_, _ = os.Stdout.Write(mediaBox("ftyp", nil))
		_, _ = os.Stdout.Write(mediaBox("moof", nil))
		const size = 2048
		_, _ = os.Stdout.Write([]byte{0, 0, size >> 8, size & 0xff, 'm', 'd', 'a', 't'})
		for {
			_, _ = os.Stdout.Write([]byte{'x'}) // Never finish the mdat before the fixture timeout.
			time.Sleep(20 * time.Millisecond)
		}
	case "exit":
		_, _ = io.WriteString(os.Stderr, strings.Repeat("user:secret (rtsp://user:secret@host/live?token=secret)\n", 4096))
		os.Exit(23)
	case "term", "ignore", "oversized":
		term := make(chan os.Signal, 1)
		if mode == "term" {
			signal.Notify(term, syscall.SIGTERM)
		} else {
			signal.Ignore(syscall.SIGTERM)
		}
		if mode == "oversized" {
			_, _ = os.Stdout.Write(make([]byte, fmp4.MaxInitBytes+1))
		} else {
			_, _ = os.Stdout.Write(mediaBox("ftyp", nil))
			_, _ = os.Stdout.Write(processTestFragment(strconv.Itoa(os.Getpid())))
		}
		<-term
		_, _ = os.Stdout.Write(processTestFragment("terminated"))
		os.Exit(0)
	default:
		os.Exit(1)
	}
}
