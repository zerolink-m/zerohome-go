// Package workersupervisor owns successive, non-overlapping Linux media worker
// generations for one authorized camera. It neither opens a source nor provides
// a sandbox. See docs/media-worker.md for the trusted launcher's obligations.
package workersupervisor

import (
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var (
	ErrBinding    = errors.New("media supervisor: invalid or unconfirmed binding")
	ErrLauncher   = errors.New("media supervisor: invalid launcher")
	ErrGeneration = errors.New("media supervisor: generation failed")
	ErrConsumer   = errors.New("media supervisor: consumer stopped")
	ErrCleanup    = errors.New("media supervisor: cleanup failed")
)

// Generation is a fresh, exclusive lease. Pin must reauthorize and independently
// attest the actual input using workerpipe.EncodeHeader, not merely echo the
// requested identity. The header is sensitive and is not authentication.
// Feed writes continuous fMP4; returning ends the generation. Accept is a
// synchronous, bounded local sink for validated records. Neither may retain
// the pipe, block on viewers or ignore cancellation. Release must invalidate
// published state, release the pin and verify isolated tree/scratch cleanup,
// even if launch failed. It runs after both callbacks and the child have joined.
type Generation struct {
	Binding workerpipe.Header
	Feed    func(context.Context, io.Writer) error
	Accept  func(context.Context, stagingpipe.Record) error
	Release func() error
}

// Supervisor is trusted application wiring, never request configuration.
// Pin and Launcher must be bounded and cancellation-aware. Pin owns cleanup on
// error. Launcher returns a fresh unstarted exec.Command for the fixed, trusted
// zerohome-media-worker (or an exec-in-place isolation shim), without arguments,
// inherited descriptors or a competing waiter. It must guarantee isolation of
// the whole process tree, private /tmp, no ambient inheritable FDs and no network.
// Only the direct child is signaled and reaped here. Never derive the executable
// from a camera, request, environment or PATH.
type Supervisor struct {
	Pin      func(context.Context) (Generation, error)
	Launcher func(context.Context) (*exec.Cmd, error)
}

// Run checks the exact authorized identity on each attempt and again on output.
// All exits (even status zero) end a live generation. Retry transient failures
// at most three times, with cancellation-aware backoff. Never relay diagnostics,
// callback errors or cancellation causes, which may contain secrets.
func (s Supervisor) Run(ctx context.Context, id int64, src store.CameraStreamSource) error {
	if s.Pin == nil || s.Launcher == nil || ctx == nil {
		return ErrBinding
	}
	desc, err := descriptor(id, src)
	if err != nil {
		return err
	}
	defer clear(desc)
	expected, err := workerpipe.EncodeHeader(id, src)
	if err != nil {
		return ErrBinding
	}
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = s.attempt(ctx, expected, desc)
		if err == ErrCleanup {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != ErrGeneration || attempt == 3 {
			return err
		}
		timer := time.NewTimer((100 * time.Millisecond) << attempt)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func descriptor(id int64, src store.CameraStreamSource) ([]byte, error) {
	fields := []string{"ZHSRC1", strconv.FormatInt(id, 10), src.Address, strconv.Itoa(src.Port), src.Path, src.Username, src.Password}
	n := len(fields) - 1
	for _, field := range fields {
		if len(field) > (16<<10)-n || strings.IndexByte(field, 0) >= 0 {
			return nil, ErrBinding
		}
		n += len(field)
	}
	if id <= 0 || strings.Contains(src.Path, "://") {
		return nil, ErrBinding
	}
	// Match the worker's syntax check only; never resolve or use the result.
	if _, err := ingest.RTSPSource(src.Address, src.Port, src.Path, src.Username, src.Password); err != nil {
		return nil, ErrBinding
	}
	b := make([]byte, 0, n)
	for i, field := range fields {
		if i != 0 {
			b = append(b, 0)
		}
		b = append(b, field...)
	}
	return b, nil
}

func (s Supervisor) attempt(parent context.Context, expected workerpipe.Header, desc []byte) (result error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	g, err := s.Pin(ctx)
	if err != nil || g.Release == nil {
		return ErrBinding
	}
	defer func() {
		cancel()
		if g.Release() != nil {
			result = ErrCleanup
		}
	}()
	if subtle.ConstantTimeCompare(g.Binding[:], expected[:]) != 1 || g.Feed == nil || g.Accept == nil || ctx.Err() != nil {
		return ErrBinding
	}
	cmd, err := s.Launcher(ctx)
	if err != nil || cmd == nil || !filepath.IsAbs(cmd.Path) || len(cmd.Args) != 1 || cmd.Args[0] != cmd.Path ||
		cmd.Process != nil || cmd.Cancel != nil || len(cmd.ExtraFiles) != 0 ||
		cmd.Stdin != nil || cmd.Stdout != nil || cmd.Stderr != nil {
		return ErrLauncher
	}
	cmd.Env = []string{}
	in, feed, err := os.Pipe()
	if err != nil {
		return ErrGeneration
	}
	defer in.Close()
	defer feed.Close()
	private, send, err := os.Pipe()
	if err != nil {
		return ErrGeneration
	}
	defer private.Close()
	defer send.Close()
	out, write, err := os.Pipe()
	if err != nil {
		return ErrGeneration
	}
	defer out.Close()
	defer write.Close()
	cmd.ExtraFiles = []*os.File{in, private, write}
	if ctx.Err() != nil || cmd.Start() != nil {
		return ErrGeneration
	}
	in.Close()
	private.Close()
	write.Close()

	// A worker can exit before it reads the descriptor, and a descriptor can
	// exceed pipe capacity. Interrupt every parent endpoint on any termination.
	wait := make(chan error, 1)
	go func() { wait <- cmd.Wait(); cancel() }()
	stopped := make(chan error, 1)
	context.AfterFunc(ctx, func() {
		// Let the worker handle SIGTERM before closing its live input: EOF
		// would otherwise turn graceful cancellation into an input failure.
		err := stop(cmd.Process, wait)
		send.Close()
		feed.Close()
		out.Close()
		stopped <- err
	})
	result = stream(ctx, cancel, g, expected, desc, send, feed, out)
	cancel()
	if <-stopped != nil {
		return ErrCleanup
	}
	return result
}

func stop(p *os.Process, wait <-chan error) error {
	select {
	case err := <-wait:
		return waitError(err)
	default:
	}
	if err := p.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		_ = p.Kill()
		<-wait
		return ErrCleanup
	}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	select {
	case err := <-wait:
		return waitError(err)
	case <-timer.C:
		_ = p.Kill()
		<-wait
		return ErrCleanup
	}
}

func waitError(err error) error {
	// Nonzero exit is a generation failure. The lease verifies tree cleanup.
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return ErrCleanup
	}
	return nil
}

func stream(ctx context.Context, cancel context.CancelFunc, g Generation, expected workerpipe.Header, desc []byte, send, feed, out *os.File) error {
	if send.SetWriteDeadline(time.Now().Add(5*time.Second)) != nil {
		return ErrGeneration
	}
	n, err := send.Write(desc)
	if send.Close() != nil || err != nil || n != len(desc) || ctx.Err() != nil {
		return ErrGeneration
	}
	fed := make(chan struct{})
	go func() {
		defer close(fed)
		defer cancel()
		_ = g.Feed(ctx, struct{ io.Writer }{feed})
	}()
	defer func() { cancel(); <-fed }()
	var got workerpipe.Header
	if out.SetReadDeadline(time.Now().Add(20*time.Second)) != nil {
		return ErrGeneration
	}
	if _, err := io.ReadFull(out, got[:]); err != nil {
		return ErrGeneration
	}
	if subtle.ConstantTimeCompare(got[:], expected[:]) != 1 {
		return ErrBinding
	}
	err = stagingpipe.Receive(ctx, out, stagingpipe.ReceiveOptions{}, func(r stagingpipe.Record) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if g.Accept(ctx, r) != nil {
			return ErrConsumer
		}
		return nil
	})
	if err == ErrConsumer {
		return err
	}
	return ErrGeneration
}
