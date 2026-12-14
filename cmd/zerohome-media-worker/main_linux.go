// Command zerohome-media-worker serves one live generation, with no arguments.
// A trusted supervisor passes three distinct anonymous pipes via ExtraFiles:
// 3: continuous fragmented MP4, 4: private source descriptor, 5: workerpipe
// output (sensitive). It must attest the pairing, relinquish duplicate ends,
// isolate the process tree and /tmp, and replace all pipes on restart.
package main

import (
	"context"
	"errors"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

var errConfig = errors.New("invalid worker configuration")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), unix.SIGTERM, unix.SIGINT, unix.SIGHUP)
	err := run(ctx, os.Args[1:], "/usr/bin")
	stop()
	// Never print errors, source data, child diagnostics or media.
	if err != nil && err != context.Cause(ctx) {
		os.Exit(1)
	}
}

// Process-wide launch policy for this single-use executable. The HLS launcher
// derives both the executable lookup and the child's environment from ours.
func run(ctx context.Context, args []string, binDir string) error {
	os.Clearenv()
	if len(args) != 0 || os.Setenv("PATH", binDir) != nil {
		return errConfig
	}
	// ExtraFiles arrive inheritable. Cover unexpected descriptors and aliases
	// too, without closing files that may already belong to the Go runtime.
	if unix.CloseRange(3, ^uint(0), unix.CLOSE_RANGE_CLOEXEC) != nil {
		return errConfig
	}
	unix.Umask(0077)
	seen := make(map[uint64]bool)
	in, err := adopt(3, unix.O_RDONLY, seen)
	if err != nil {
		return err
	}
	defer in.Close()
	private, err := adopt(4, unix.O_RDONLY, seen)
	if err != nil {
		return err
	}
	defer private.Close()
	out, err := adopt(5, unix.O_WRONLY, seen)
	if err != nil {
		return err
	}
	defer out.Close()
	stop := context.AfterFunc(ctx, func() { private.Close() })
	id, src, err := descriptor(private)
	stop()
	private.Close()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err != nil {
		return err
	}
	// Keep both HLS output and child-created temporary files under one
	// private root. stream waits for the direct child before returning.
	scratch, err := os.MkdirTemp("/tmp", "zerohome-worker-")
	if err != nil {
		return errConfig
	}
	err = os.Setenv("TMPDIR", scratch)
	if err == nil {
		err = stream(ctx, in, out, id, src)
	}
	if os.RemoveAll(scratch) != nil {
		return errConfig
	}
	return err
}

func adopt(fd, mode int, seen map[uint64]bool) (*os.File, error) {
	var st unix.Stat_t
	var fs unix.Statfs_t
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_ACCMODE != mode || flags&(unix.O_PATH|unix.O_DIRECT) != 0 ||
		unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO ||
		unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.PIPEFS_MAGIC || seen[st.Ino] {
		return nil, errConfig
	}
	seen[st.Ino] = true
	// Register with the Go poller so Close interrupts blocked reads and
	// Produce can enforce deadlines even when the consumer stops reading.
	unix.CloseOnExec(fd)
	if unix.SetNonblock(fd, true) != nil {
		return nil, errConfig
	}
	f := os.NewFile(uintptr(fd), "worker-pipe")
	if f.SetDeadline(time.Time{}) != nil {
		f.Close()
		return nil, errConfig
	}
	return f, nil
}

// Exactly seven NUL-separated fields followed by EOF within five seconds:
// ZHSRC1, decimal camera ID, address, decimal port, path, username, password.
// No final delimiter. Preserve exact field bytes for the workerpipe digest.
func descriptor(f *os.File) (int64, store.CameraStreamSource, error) {
	const limit = 16 << 10
	var empty store.CameraStreamSource
	if f.SetReadDeadline(time.Now().Add(5*time.Second)) != nil {
		return 0, empty, errConfig
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(b) > limit {
		return 0, empty, errConfig
	}
	v := strings.SplitN(string(b), "\x00", 8)
	if len(v) != 7 || v[0] != "ZHSRC1" || strings.Contains(v[4], "://") {
		return 0, empty, errConfig
	}
	id, err := strconv.ParseInt(v[1], 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != v[1] {
		return 0, empty, errConfig
	}
	port, err := strconv.Atoi(v[3])
	if err != nil || strconv.Itoa(port) != v[3] {
		return 0, empty, errConfig
	}
	// Reuse source validation only. Never resolve, dial or pass it to FFmpeg.
	if _, err := ingest.RTSPSource(v[2], port, v[4], v[5], v[6]); err != nil {
		return 0, empty, errConfig
	}
	return id, store.CameraStreamSource{Address: v[2], Port: port, Path: v[4], Username: v[5], Password: v[6]}, nil
}

func stream(parent context.Context, in, out *os.File, id int64, src store.CameraStreamSource) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// This private hub has exactly two subscribers: Produce and HLS.
		// Don't lose early fragments to bounded GOP replay on a fast pipe.
		poll := time.NewTicker(time.Millisecond)
		defer poll.Stop()
		for hub.Viewers() != 2 {
			select {
			case <-ctx.Done():
				return
			case <-poll.C:
			}
		}
		poll.Stop()
		buf := make([]byte, 32<<10)
		for ctx.Err() == nil {
			n, err := in.Read(buf)
			if err != nil || hub.Feed(gen, buf[:n]) != nil {
				// EOF is loss of a live generation, not a request to flush.
				hub.Reset(nil)
				return
			}
		}
	}()
	err := workerpipe.Produce(ctx, out, id, src, hub, gen)
	cancel()
	in.Close()
	<-done
	return err
}
