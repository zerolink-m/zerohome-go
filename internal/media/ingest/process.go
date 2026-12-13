package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
)

var (
	ErrInvalidRTSPURL     = errors.New("invalid RTSP input URL")
	ErrProcessStart       = errors.New("cannot start media process")
	ErrProcessExit        = errors.New("media process exited unsuccessfully")
	ErrProcessOutput      = errors.New("media process output did not complete")
	ErrProcessFirstOutput = errors.New("media process did not produce its first fragment in time")
	ErrProcessStalled     = errors.New("media process stopped producing fragments")
)

const (
	rtspTimeout          = 10 * time.Second
	processOutputTimeout = 10 * time.Second
	processGrace         = 3 * time.Second
	processGroupEnv      = "ZEROHOME_INGEST_PROCESS_GROUP"
)

// RunRTSP runs one FFmpeg process against an explicitly supplied RTSP source,
// such as the URL returned by RTSPSource.
// It begins a new Hub generation and waits for the child to be reaped. Callers
// should cancel and await this run before starting a replacement on the same
// Hub. A clean process exit returns nil and ends subscriptions with io.EOF.
// A ten-second deadline applies to the first complete media fragment and to
// each subsequent gap between fragments. A timeout cancels the run; it does
// not restart it. URL validation checks syntax only, not the egress policy.
// By default, cancellation sends SIGTERM to FFmpeg, then kills it if it is
// still running after three seconds. Set ZEROHOME_INGEST_PROCESS_GROUP=1 in
// staging to signal FFmpeg's process group instead. That mode requires Linux
// 6.9+ with pidfd group signaling allowed; it does not fall back on failure.
func RunRTSP(ctx context.Context, hub *Hub, rawURL string) error {
	argv, err := rtspProcessArgs(rawURL)
	if err != nil {
		return err
	}
	return runProcess(ctx, hub, argv, processGrace)
}

// RunRTSPGeneration is like RunRTSP, but uses the generation supplied by the
// caller. This lets the caller reset the Hub and subscribe before the first
// fragment is published. Only that generation is reset when the run ends.
func RunRTSPGeneration(ctx context.Context, hub *Hub, generation uint64, rawURL string) error {
	return runRTSPGeneration(ctx, hub, generation, rawURL, os.Getenv(processGroupEnv) == "1")
}

// RunRTSPGenerationWithProcessGroup runs a preselected generation with Linux
// pidfd-backed process-group cleanup, regardless of the ambient environment.
// It fails closed if process-group support is unavailable.
func RunRTSPGenerationWithProcessGroup(ctx context.Context, hub *Hub, generation uint64, rawURL string) error {
	return runRTSPGeneration(ctx, hub, generation, rawURL, true)
}

func runRTSPGeneration(ctx context.Context, hub *Hub, generation uint64, rawURL string, processGroup bool) error {
	argv, err := rtspProcessArgs(rawURL)
	if err != nil {
		hub.finishGeneration(generation, err)
		return err
	}
	return runProcessGenerationWithTimeout(ctx, hub, generation, argv, processGrace, processGroup, processOutputTimeout)
}

func rtspProcessArgs(rawURL string) ([]string, error) {
	// Never return a parse error from net/url: it includes the rejected input.
	if !strings.HasPrefix(rawURL, "rtsp://") || strings.ContainsAny(rawURL, "#\\") ||
		strings.ContainsFunc(rawURL, badURLRune) {
		return nil, ErrInvalidRTSPURL
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return nil, ErrInvalidRTSPURL
	}
	port := u.Port()
	if port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, ErrInvalidRTSPURL
		}
	}
	if strings.HasPrefix(u.Host, "[") {
		if ip, err := netip.ParseAddr(u.Hostname()); err != nil || !ip.Is6() {
			return nil, ErrInvalidRTSPURL
		}
	} else if strings.Contains(u.Hostname(), ":") {
		return nil, ErrInvalidRTSPURL
	}
	if strings.HasSuffix(u.Host, ":") {
		return nil, ErrInvalidRTSPURL
	}
	if _, err := url.QueryUnescape(u.RawQuery); err != nil {
		return nil, ErrInvalidRTSPURL
	}
	return []string{
		"ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning",
		"-rtsp_transport", "tcp", "-timeout", strconv.FormatInt(rtspTimeout.Microseconds(), 10),
		"-fflags", "nobuffer", "-analyzeduration", "1000000", "-probesize", "1000000",
		"-i", rawURL, "-map", "0:v:0", "-map", "0:a:0?",
		"-c:v", "copy", "-c:a", "aac", "-ar", "48000", "-ac", "1", "-b:a", "64k",
		"-f", "mp4", "-movflags", "frag_keyframe+empty_moov+default_base_moof",
		"-frag_size", strconv.Itoa(fmp4.MuxFragmentBytes), "pipe:1",
	}, nil
}

// runProcess accepts trusted argv for local tests. It never uses a shell.
func runProcess(ctx context.Context, hub *Hub, argv []string, grace time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return runProcessGeneration(ctx, hub, hub.Reset(nil), argv, grace)
}

func runProcessGeneration(ctx context.Context, hub *Hub, generation uint64, argv []string, grace time.Duration) error {
	return runProcessGenerationWithTimeout(ctx, hub, generation, argv, grace, os.Getenv(processGroupEnv) == "1", processOutputTimeout)
}

func runProcessGenerationWithTimeout(ctx context.Context, hub *Hub, generation uint64, argv []string, grace time.Duration, processGroup bool, outputTimeout time.Duration) (runErr error) {
	defer func() { hub.finishGeneration(generation, runErr) }()
	hub.mu.Lock()
	current := hub.generation == generation
	hub.mu.Unlock()
	if !current {
		return ErrStaleProducer
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(argv) == 0 {
		return ErrProcessStart
	}

	processCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	output := newProcessOutput(processCtx, cancel, hub, generation, outputTimeout)
	wait, startErr := startProcess(processCtx, argv, output, grace, processGroup)
	var err error
	if startErr == nil {
		err = wait() // Do not release the generation before the child is reaped.
	}
	output.stopTimer()
	if cause := context.Cause(processCtx); cause == ErrProcessFirstOutput || cause == ErrProcessStalled {
		return cause
	}
	if output.err != nil {
		return output.err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if startErr != nil {
		return ErrProcessStart
	}
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			if code := exit.ExitCode(); code >= 0 {
				return fmt.Errorf("%w (code %d)", ErrProcessExit, code)
			}
			return ErrProcessExit
		}
		return ErrProcessOutput
	}
	return nil
}

func startProcess(ctx context.Context, argv []string, output *processOutput, grace time.Duration, processGroup bool) (func() error, error) {
	// FFREPORT can independently write the full command line to a log file.
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, "FFREPORT=")
	})
	// WaitDelay bounds draining stdout if an inherited copy of the pipe
	// outlives the direct child. Stderr goes to the null device: diagnostics
	// may contain credentials, including outside of URL userinfo.
	if processGroup {
		p, err := procgroup.Start(ctx, procgroup.Options{
			Env: env, Stdout: output, TermGrace: grace, WaitDelay: grace,
		}, argv[0], argv[1:]...)
		if err != nil {
			return nil, err
		}
		return p.Wait, nil
	}

	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = env
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = grace
	cmd.Stdout = output
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd.Wait, nil
}

type processOutput struct {
	hub        *Hub
	generation uint64
	ctx        context.Context
	cancel     context.CancelCauseFunc
	timeout    time.Duration
	err        error // Written only by os/exec's stdout copier; read after Wait.

	// Serialize publishing with expiry and timer teardown. Only the timer
	// callback reschedules the timer; writes move the deadline forward.
	mu          sync.Mutex
	timer       *time.Timer // nil once stopped or timed out
	deadline    time.Time
	hasFragment bool
}

func newProcessOutput(ctx context.Context, cancel context.CancelCauseFunc, hub *Hub, generation uint64, timeout time.Duration) *processOutput {
	o := &processOutput{ctx: ctx, cancel: cancel, hub: hub, generation: generation, timeout: timeout}
	o.mu.Lock()
	o.deadline = time.Now().Add(timeout)
	o.timer = time.AfterFunc(timeout, o.checkDeadline)
	o.mu.Unlock()
	return o
}

func (o *processOutput) checkDeadline() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.timer == nil || o.ctx.Err() != nil {
		return
	}
	if left := time.Until(o.deadline); left > 0 {
		o.timer.Reset(left)
		return
	}
	o.expireLocked()
}

func (o *processOutput) expireLocked() {
	reason := ErrProcessFirstOutput
	if o.hasFragment {
		reason = ErrProcessStalled
	}
	o.cancel(reason)
	// If parent cancellation won, preserve graceful output draining. If the
	// watchdog won, don't publish late media or replace its terminal reason.
	if context.Cause(o.ctx) == reason {
		o.stopTimerLocked()
	}
}

func (o *processOutput) stopTimer() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stopTimerLocked()
}

func (o *processOutput) stopTimerLocked() {
	if o.timer != nil {
		o.timer.Stop()
		o.timer = nil
	}
}

func (o *processOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.timer != nil && o.err == nil && o.ctx.Err() == nil && !time.Now().Before(o.deadline) {
		// Don't let a late write extend the deadline before the timer runs.
		o.expireLocked()
	}
	if o.timer != nil && o.err == nil {
		published, err := o.hub.feed(o.generation, p)
		switch {
		case err != nil:
			o.err = err
			o.cancel(err)
		case published:
			o.hasFragment = true
			o.deadline = time.Now().Add(o.timeout)
		}
	}
	// Keep draining during shutdown so the child can exit gracefully even
	// when its output can no longer be published.
	return len(p), nil
}
