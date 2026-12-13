//go:build linux && staging_media

// Command zerohome-media-fixture exports one synthetic stream. Run it only
// inside the staging launcher, with stdout attached to the supervisor's pipe.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"golang.org/x/sys/unix"
)

const (
	sourceEnv            = "ZEROHOME_STAGING_MEDIA_URL"
	fixtureURL           = "rtsp://10.77.0.2:8554/synthetic"
	consumerClosedStatus = 3
)

var (
	errSource = errors.New("requires the exact launcher fixture URL and no arguments")
	errBridge = errors.New("stdout must be a pollable write end of an anonymous pipe")
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	defer cancel()
	// Go otherwise exits on a broken stdout pipe before we can reap FFmpeg.
	signal.Ignore(syscall.SIGPIPE)
	status, message := workerStatus(runWorker(ctx, os.Args[1:], os.Getenv(sourceEnv)))
	if message != "" {
		fmt.Fprintln(os.Stderr, "media-fixture:", message)
	}
	if status != 0 {
		os.Exit(status)
	}
}

func runWorker(ctx context.Context, args []string, source string) error {
	// Exact equality is an input check, not an attestation of isolation.
	// The launcher enforces the TCP tuple and owns the network/mount policy.
	if len(args) != 0 || source != fixtureURL {
		return errSource
	}
	out, err := adoptBridge(1)
	if err != nil {
		return err
	}
	defer out.Close()
	// Ingest resolves ffmpeg on PATH. Use only the launcher's fixed binary
	// directory and don't pass the source setting or ambient settings to children.
	os.Clearenv()
	if os.Setenv("PATH", "/bin") != nil || os.Setenv("HOME", "/tmp") != nil || os.Setenv("LC_ALL", "C") != nil {
		return errMediaStart
	}
	return produce(ctx, out, func(ctx context.Context, hub *ingest.Hub, generation uint64) error {
		return ingest.RunRTSPGenerationWithProcessGroup(ctx, hub, generation, fixtureURL)
	})
}

func adoptBridge(fd int) (*os.File, error) {
	var st unix.Stat_t
	var fs unix.Statfs_t
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_ACCMODE != unix.O_WRONLY || flags&unix.O_PATH != 0 ||
		unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO ||
		unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.PIPEFS_MAGIC {
		return nil, errBridge
	}
	// The supervisor must relinquish copies of this end. Nonblocking mode is
	// shared by duplicates; set it before os.NewFile registers the descriptor.
	unix.CloseOnExec(fd)
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, errBridge
	}
	out := os.NewFile(uintptr(fd), "media-bridge")
	if err := out.SetWriteDeadline(time.Time{}); err != nil {
		out.Close()
		return nil, errBridge
	}
	return out, nil
}

// Only fixed messages cross stderr, never child diagnostics, URL or paths.
func workerStatus(err error) (int, string) {
	switch {
	case err == nil, errors.Is(err, context.Canceled):
		return 0, ""
	case errors.Is(err, unix.EPIPE):
		return consumerClosedStatus, "consumer closed media pipe"
	}
	for _, safe := range []error{errSource, errBridge, errMediaStart, errMediaEnded, errSnapshot,
		errReady, errFragmentStall, errHLSStall, errBridgeWrite} {
		if errors.Is(err, safe) {
			return 1, safe.Error()
		}
	}
	return 1, "media export failed"
}
