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
	"syscall"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
)

var (
	ErrInvalidRTSPURL = errors.New("invalid RTSP input URL")
	ErrProcessStart   = errors.New("cannot start media process")
	ErrProcessExit    = errors.New("media process exited unsuccessfully")
	ErrProcessOutput  = errors.New("media process output did not complete")
)

const (
	rtspTimeout     = 10 * time.Second
	processGrace    = 3 * time.Second
	processGroupEnv = "ZEROHOME_INGEST_PROCESS_GROUP"
)

// RunRTSP runs one FFmpeg process against an explicitly supplied RTSP source,
// such as the URL returned by RTSPSource.
// It begins a new Hub generation and waits for the child to be reaped. Callers
// should cancel and await this run before starting a replacement on the same
// Hub. A clean process exit returns nil and ends subscriptions with io.EOF.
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
		resetProcessGeneration(hub, generation, err)
		return err
	}
	return runProcessGenerationWithMode(ctx, hub, generation, argv, processGrace, processGroup)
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

func resetProcessGeneration(hub *Hub, generation uint64, reason error) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.generation == generation {
		hub.reset(reason)
	}
}

func runProcessGeneration(ctx context.Context, hub *Hub, generation uint64, argv []string, grace time.Duration) error {
	return runProcessGenerationWithMode(ctx, hub, generation, argv, grace, os.Getenv(processGroupEnv) == "1")
}

func runProcessGenerationWithMode(ctx context.Context, hub *Hub, generation uint64, argv []string, grace time.Duration, processGroup bool) (runErr error) {
	defer func() { resetProcessGeneration(hub, generation, runErr) }()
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

	processCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	output := &processOutput{hub: hub, generation: generation, cancel: cancel}
	wait, err := startProcess(processCtx, argv, output, grace, processGroup)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrProcessStart
	}
	err = wait()
	if output.err != nil {
		return output.err
	}
	if ctx.Err() != nil {
		return ctx.Err()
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
	cancel     context.CancelFunc
	err        error // Written only by os/exec's stdout copier; read after Wait.
}

func (o *processOutput) Write(p []byte) (int, error) {
	if o.err == nil {
		o.err = o.hub.Feed(o.generation, p)
		if o.err != nil {
			o.cancel()
		}
	}
	// Keep draining during shutdown so the child can exit gracefully even
	// when its output can no longer be published.
	return len(p), nil
}
