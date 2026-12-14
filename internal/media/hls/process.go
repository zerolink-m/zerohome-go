package hls

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"golang.org/x/sys/unix"
)

var (
	ErrProcessStart = errors.New("hls: cannot start FFmpeg")
	ErrProcessExit  = errors.New("hls: FFmpeg exited")
	ErrProcessInput = errors.New("hls: FFmpeg input ended")
	ErrReadyTimeout = errors.New("hls: no finished segment before startup deadline")
	ErrProcessStall = errors.New("hls: FFmpeg stopped publishing new segments")
)

const (
	processPlaylist = "playlist.m3u8"
	processPoll     = 50 * time.Millisecond
	processDrain    = 10 * time.Second
	processGrace    = 2 * time.Second
)

// ProcessOptions configures a scratch FFmpeg run. Zero values select ffmpeg on
// PATH, two-second segments, a ten-second startup deadline and a fifteen-second
// stall deadline. SegmentDuration must be at least one second when set, and
// actual cuts follow encoder keyframes. Binary is a trusted FFmpeg executable
// with libx264 support, not a command line.
type ProcessOptions struct {
	Binary          string
	SegmentDuration time.Duration
	ReadyTimeout    time.Duration
	StallTimeout    time.Duration
}

// Process is a single local live-HLS run. It owns its subscription, child and
// private temporary output. It does not own the Hub or restart itself.
type Process struct {
	run    *Run
	source ingest.Generation
	ctx    context.Context
	dir    string
	cancel context.CancelFunc
	ready  chan struct{}
	done   chan struct{}
	err    error // published by closing done
}

// StartProcess reserves a run and starts FFmpeg with replayed fMP4 from hub on
// stdin. There is no direct-source fallback. The context governs the entire
// run, not just startup. WaitReady checks for the first complete playlist;
// Wait waits for exit, reaping and scratch cleanup. Reuse t across restarts.
func StartProcess(ctx context.Context, t *Timeline, hub *ingest.Hub, opts ProcessOptions) (*Process, error) {
	if hub == nil {
		return nil, ErrProcessStart
	}
	return startGeneration(ctx, t, hub, hub.Generation(), opts)
}

// StartProcessGeneration is StartProcess pinned to a caller-selected generation.
// A concurrent reset must never redirect the child to a replacement source.
func StartProcessGeneration(ctx context.Context, t *Timeline, hub *ingest.Hub, generation uint64, opts ProcessOptions) (*Process, error) {
	if hub == nil {
		return nil, ErrProcessStart
	}
	source := hub.Generation()
	if source.ID != generation {
		return nil, ingest.ErrStaleProducer
	}
	return startGeneration(ctx, t, hub, source, opts)
}

func startGeneration(ctx context.Context, t *Timeline, hub *ingest.Hub, source ingest.Generation, opts ProcessOptions) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if t == nil || t.window <= 0 || t.window > math.MaxInt32 ||
		opts.SegmentDuration < 0 || opts.ReadyTimeout < 0 || opts.StallTimeout < 0 {
		return nil, ErrProcessStart
	}
	if opts.Binary == "" {
		opts.Binary = "ffmpeg"
	}
	if opts.SegmentDuration == 0 {
		opts.SegmentDuration = 2 * time.Second
	}
	// FFmpeg measures muxer duration in microseconds and emits an integer HLS
	// target duration. Sub-second targets are not useful for this live format.
	if opts.SegmentDuration < time.Second {
		return nil, ErrProcessStart
	}
	if opts.ReadyTimeout == 0 {
		opts.ReadyTimeout = 10 * time.Second
	}
	if opts.StallTimeout == 0 {
		opts.StallTimeout = 15 * time.Second
	}

	run, err := t.Start()
	if err != nil {
		return nil, err
	}
	var started bool
	defer func() {
		if !started {
			run.Stop()
		}
	}()
	if run.StartSequence() >= math.MaxInt64 {
		return nil, ErrSequenceExhausted
	}
	dir, err := os.MkdirTemp("", "zerohome-hls-")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrProcessStart, err)
	}
	defer func() {
		if !started {
			_ = os.RemoveAll(dir)
		}
	}()
	input, writer, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrProcessStart, err)
	}
	defer input.Close() // the child gets its own descriptor
	sub, ok := hub.SubscribeGeneration(source.ID)
	if !ok {
		_ = writer.Close()
		return nil, ingest.ErrStaleProducer
	}
	procCtx, cancel := context.WithCancel(ctx)
	defer func() {
		if !started {
			cancel()
			sub.Close()
			_ = writer.Close()
		}
	}()

	args := []string{
		"-hide_banner", "-nostdin", "-loglevel", "warning",
		"-analyzeduration", "1000000", "-probesize", "1000000",
		"-protocol_whitelist", "pipe", "-f", "mov", "-i", "pipe:0",
		"-map", "0:v:0", "-map", "0:a:0?",
		"-c:v", "libx264", "-profile:v", "main", "-level", "4.0",
		"-preset", "veryfast", "-tune", "zerolatency", "-pix_fmt", "yuv420p",
		"-g", "30", "-keyint_min", "30", "-c:a", "copy",
		"-f", "hls", "-start_number", strconv.FormatUint(run.StartSequence(), 10),
		"-hls_time", strconv.FormatFloat(opts.SegmentDuration.Seconds(), 'f', 6, 64),
		"-hls_list_size", strconv.Itoa(t.window),
		"-hls_flags", "program_date_time+temp_file",
		"-hls_segment_filename", run.SegmentPattern(), processPlaylist,
	}
	cmd := exec.CommandContext(procCtx, opts.Binary, args...)
	cmd.Dir = dir // relative output paths keep the playlist URIs as basenames
	cmd.Env = slices.DeleteFunc(cmd.Environ(), func(s string) bool { return strings.HasPrefix(s, "FFREPORT=") })
	cmd.Stdin = input
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = processGrace // escalate to kill of the direct child; no exec I/O copier
	if err := cmd.Start(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: %w", ErrProcessStart, err)
	}
	p := &Process{run: run, source: source, ctx: procCtx, dir: dir, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{})}
	started = true
	go p.supervise(procCtx, cmd, sub, writer, opts)
	return p, nil
}

// WaitReady waits for the first validated playlist or a terminal error. Its
// context only limits the wait; it does not stop the child.
func (p *Process) WaitReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return p.err
	case <-p.ready:
		select {
		case <-p.done:
			return p.err
		default:
			return nil
		}
	}
}

// Done closes after the run is reaped and cleaned up.
func (p *Process) Done() <-chan struct{} { return p.done }

// Wait returns the terminal error. A live child exiting, even with status zero,
// ends the run; an explicit stop normally reports context.Canceled.
func (p *Process) Wait() error {
	<-p.done
	return p.err
}

// Stop cancels and waits for this run. It may be called repeatedly.
func (p *Process) Stop() error {
	p.cancel()
	return p.Wait()
}

// live fences reads immediately on source loss or cancellation, before the
// child has finished draining and the timeline can safely be released.
func (p *Process) live() bool {
	select {
	case <-p.source.Ended:
		return false
	default:
		return p.ctx.Err() == nil
	}
}

// Playlist never returns a later run's snapshot, even after timeline reuse.
func (p *Process) Playlist() string {
	t := p.run.timeline
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active != p.run || !p.live() {
		return ""
	}
	return t.playlist
}

// OpenSegment opens an exactly matching retained regular file from this run
// only, without following symlinks. A concurrent eviction or stop can return
// os.ErrNotExist. The caller closes the file; it may remain readable after unlink.
func (p *Process) OpenSegment(name string) (*os.File, error) {
	t := p.run.timeline
	t.mu.Lock()
	retained := t.active == p.run && slices.Contains(t.names, name)
	t.mu.Unlock()
	if !retained {
		return nil, os.ErrNotExist
	}
	// Resolve the exact basename below the private output directory. FFmpeg
	// publishes by rename, so checking the path before opening it is not enough.
	dir, err := unix.Open(p.dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENXIO) {
		return nil, os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size <= 0 || st.Nlink > 1 || !p.live() {
		_ = unix.Close(fd)
		return nil, os.ErrNotExist
	}
	return os.NewFile(uintptr(fd), name), nil
}

func (p *Process) supervise(ctx context.Context, cmd *exec.Cmd, sub *ingest.Subscription, writer *os.File, opts ProcessOptions) {
	exit := make(chan error, 1)
	go func() { exit <- cmd.Wait() }()
	feed := make(chan error, 1)
	go func() {
		feed <- feedProcess(ctx, sub, writer)
	}()
	p.err = p.monitor(ctx, exit, feed, sub, writer, opts)
	// Invalidate the playlist before deleting files. Keep the timeline reserved
	// until the child and feeder have stopped, as enforced by monitor.
	p.run.Stop()
	if err := os.RemoveAll(p.dir); err != nil {
		p.err = errors.Join(p.err, err)
	}
	close(p.done)
}

func (p *Process) monitor(ctx context.Context, exit, feed <-chan error, sub *ingest.Subscription, writer *os.File, opts ProcessOptions) error {
	defer func() {
		p.cancel()
		_ = writer.Close() // also unblocks a pending write
		if exit != nil {
			<-exit
		}
		if feed != nil {
			<-feed
		}
	}()
	poll := time.NewTicker(processPoll)
	defer poll.Stop()
	deadline := time.NewTimer(opts.ReadyTimeout)
	defer deadline.Stop()
	next := p.run.StartSequence()
	ready := false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.source.Ended:
			return fmt.Errorf("%w: %w", ErrProcessInput, sub.Err())
		case err := <-exit:
			exit = nil
			if ctx.Err() != nil {
				return ctx.Err()
			}
			var status *exec.ExitError
			if errors.As(err, &status) && status.ExitCode() >= 0 {
				return fmt.Errorf("%w (status %d)", ErrProcessExit, status.ExitCode())
			}
			return ErrProcessExit
		case err := <-feed:
			feed = nil
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: %w", ErrProcessInput, err)
		case <-deadline.C:
			if ready {
				return ErrProcessStall
			}
			return ErrReadyTimeout
		case <-poll.C:
			following, err := p.publish(next)
			if err != nil {
				return err
			}
			if following > next {
				next = following
				deadline.Reset(opts.StallTimeout)
				if !ready {
					ready = true
					close(p.ready)
				}
			}
		}
	}
}

func feedProcess(ctx context.Context, sub *ingest.Subscription, writer *os.File) error {
	defer sub.Close()
	for {
		chunk, err := sub.Next(ctx)
		if err != nil {
			return err
		}
		if err := writer.SetWriteDeadline(time.Now().Add(processDrain)); err != nil {
			return err
		}
		if _, err := writer.Write(chunk); err != nil {
			return err
		}
	}
}

func (p *Process) publish(next uint64) (uint64, error) {
	f, err := os.Open(filepath.Join(p.dir, processPlaylist))
	if errors.Is(err, os.ErrNotExist) {
		return next, nil
	}
	if err != nil {
		return next, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxPlaylistBytes+1))
	_ = f.Close()
	if err != nil {
		return next, err
	}
	snapshot, err := p.run.parse(string(data), p.run.timeline.window)
	if err != nil {
		return next, err
	}
	if snapshot.next <= next {
		return next, nil
	}
	for _, name := range snapshot.names {
		info, err := os.Lstat(filepath.Join(p.dir, name))
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return next, fmt.Errorf("%w: expected a finished segment", ErrInvalidPlaylist)
		}
	}
	evicted, err := p.run.Publish(string(data))
	if err != nil {
		return next, err
	}
	for _, name := range evicted {
		if err := os.Remove(filepath.Join(p.dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return next, err
		}
	}
	// Polls can skip snapshots. Remove finished segments older than this window
	// that never entered the timeline too. Never remove an in-progress .tmp.
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		return next, err
	}
	_, suffix, _ := strings.Cut(p.run.SegmentPattern(), "%d")
	for _, e := range entries {
		number, ok := strings.CutPrefix(e.Name(), "seg_")
		if !ok {
			continue
		}
		number, ok = strings.CutSuffix(number, suffix)
		if !ok {
			continue
		}
		if seq, ok := decimalUint(number); ok && seq < snapshot.first && !p.run.timeline.HasSegment(e.Name()) {
			if err := os.Remove(filepath.Join(p.dir, e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				return next, err
			}
		}
	}
	return snapshot.next, nil
}
