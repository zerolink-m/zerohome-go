//go:build linux && staging_media

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"golang.org/x/sys/unix"
)

func TestRejectSourceBeforeOpeningBridge(t *testing.T) {
	for _, source := range []string{"", fixtureURL + "?secret=hidden", "rtsp://user:secret@example.invalid/synthetic", strings.ToUpper(fixtureURL)} {
		if err := runWorker(context.Background(), nil, source); err != errSource {
			t.Fatal("accepted non-launcher source")
		}
	}
	if err := runWorker(context.Background(), []string{"--source=hidden"}, fixtureURL); err != errSource {
		t.Fatal("accepted arguments")
	}
	if status, msg := workerStatus(errors.Join(errMediaStart, errors.New("secret"))); status != 1 || strings.Contains(msg, "secret") {
		t.Fatal("unredacted error")
	}
}

func TestAdoptBridge(t *testing.T) {
	var ends [2]int
	if err := unix.Pipe(ends[:]); err != nil {
		t.Fatal(err)
	}
	defer unix.Close(ends[0])
	out, err := adoptBridge(ends[1])
	if err != nil {
		unix.Close(ends[1])
		t.Fatal(err)
	}
	defer out.Close()
	if flags, err := unix.FcntlInt(uintptr(ends[1]), unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
		t.Fatal("pipe not marked close-on-exec")
	}
	if _, err := adoptBridge(ends[0]); err != errBridge {
		t.Fatal("accepted read end")
	}
	f, err := os.CreateTemp(t.TempDir(), "not-a-pipe")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := adoptBridge(int(f.Fd())); err != errBridge {
		t.Fatal("accepted file")
	}
	name := filepath.Join(t.TempDir(), "named-fifo")
	if err := unix.Mkfifo(name, 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := unix.Open(name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(reader)
	fd, err := unix.Open(name, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	if _, err := adoptBridge(fd); err != errBridge {
		t.Fatal("accepted named FIFO")
	}
}

func TestCollectSnapshot(t *testing.T) {
	const first = "seg_8_ABCDEFGHIJKLMNOPQRSTUVWXYZ-0.ts"
	const second = "seg_9_ABCDEFGHIJKLMNOPQRSTUVWXYZ-0.ts"
	const playlist = "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:8\n#EXTINF:1,\n" + first + "\n#EXTINF:1,\n" + second + "\n"
	path := filepath.Join(t.TempDir(), "asset")
	if err := os.WriteFile(path, []byte{1, 2, 3}, 0600); err != nil {
		t.Fatal(err)
	}
	var opens []string
	evicted := false
	open := func(name string) (*os.File, error) {
		opens = append(opens, name)
		if evicted && name == second {
			return nil, os.ErrNotExist
		}
		return os.Open(path)
	}
	if snap, next, err := collectSnapshot(playlist, 9, open); err != nil || next != 10 || snap == nil || len(snap.Assets) != 2 || opens[0] != first || opens[1] != second {
		t.Fatal("did not collect an advancing window with unchanged first sequence")
	}
	if snap, next, err := collectSnapshot(playlist, 10, open); err != nil || next != 10 || snap != nil || len(opens) != 2 {
		t.Fatal("reopened an unchanged snapshot")
	}
	evicted = true
	if snap, next, err := collectSnapshot(playlist, 9, open); err != nil || next != 9 || snap != nil || len(opens) != 4 {
		t.Fatal("did not discard batch on eviction")
	}
	if _, _, err := collectSnapshot(strings.Replace(playlist, second, "../"+second, 1), 0, open); err != errSnapshot || len(opens) != 4 {
		t.Fatal("attempted to open a non-basename")
	}
	if err := os.Truncate(path, stagingpipe.MaxTSBytes+1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := collectSnapshot(playlist, 0, open); err != errSnapshot {
		t.Fatal("accepted oversized segment")
	}
}

// The only real child here is local FFmpeg; the fixture runner is fed by a
// lavfi generator instead of making any network connection.
func TestOfflineFFmpegProducer(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to run the offline producer test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	t.Setenv("TMPDIR", t.TempDir())
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	defer r.Close()
	result := make(chan error, 1)
	go func() {
		result <- produce(ctx, w, func(ctx context.Context, hub *ingest.Hub, generation uint64) error {
			cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
				"-re", "-f", "lavfi", "-i", "testsrc2=size=160x90:rate=8", "-an", "-threads", "1",
				"-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency", "-g", "8",
				"-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1")
			cmd.Stdout = hubFeed{hub, generation}
			return cmd.Run()
		})
		w.Close()
	}()
	var init, fragments, snapshots int
	err = stagingpipe.Receive(ctx, r, stagingpipe.ReceiveOptions{}, func(record stagingpipe.Record) error {
		switch record.Kind {
		case stagingpipe.Init:
			init++
		case stagingpipe.Fragment:
			fragments++
		case stagingpipe.HLS:
			snapshots++
			if snapshots == 2 {
				return r.Close()
			}
		}
		return nil
	})
	// Close on any error so producer teardown does not depend on test success.
	r.Close()
	if runErr := <-result; !errors.Is(runErr, unix.EPIPE) {
		t.Fatalf("expected consumer closed, got %v (receiver: %v)", runErr, err)
	}
	if status, _ := workerStatus(unix.EPIPE); status != consumerClosedStatus {
		t.Fatal("consumer close did not get its own status")
	}
	if init != 1 || fragments < 2 || snapshots != 2 {
		t.Fatalf("incomplete stream: %d init, %d fragments, %d snapshots", init, fragments, snapshots)
	}
	if entries, err := os.ReadDir(os.Getenv("TMPDIR")); err != nil || len(entries) != 0 {
		t.Fatal("scratch was not cleaned on consumer close")
	}
}

// Opt in only on the reviewed staging host. All network setup and traffic are
// owned by the launcher; the test process only receives the anonymous pipe.
func TestLauncherProducer(t *testing.T) {
	launcher, mtx, worker := os.Getenv("ZEROHOME_TEST_MEDIA_LAUNCHER"), os.Getenv("ZEROHOME_TEST_MEDIAMTX"), os.Getenv("ZEROHOME_TEST_MEDIA_WORKER")
	if launcher == "" && mtx == "" && worker == "" {
		t.Skip("requires local staging launcher, MediaMTX and tagged worker paths")
	}
	if !filepath.IsAbs(launcher) || !filepath.IsAbs(mtx) || !filepath.IsAbs(worker) {
		t.Fatal("all three integration binaries/scripts require absolute paths")
	}
	backend := os.Getenv("ZEROHOME_TEST_MEDIA_BACKEND")
	if backend != "nft" && backend != "iptables" {
		t.Fatal("select nft or iptables explicitly for integration")
	}
	// Let the launcher enforce its own cleanup and lifetime ceilings. The
	// test itself times out waiting for initial media rather than killing it.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	cmd := exec.Command(launcher, "cli-media", "--backend", backend, mtx, worker)
	cmd.ExtraFiles = []*os.File{w} // fd 3; launcher alone makes it worker stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	defer cancel()
	var init, fragments, snapshots int
	stop := errors.New("observed advancing launcher media")
	readErr := stagingpipe.Receive(ctx, r, stagingpipe.ReceiveOptions{ReadyTimeout: 75 * time.Second}, func(rec stagingpipe.Record) error {
		switch rec.Kind {
		case stagingpipe.Init:
			init++
		case stagingpipe.Fragment:
			fragments++
		case stagingpipe.HLS:
			snapshots++
		}
		if init == 1 && fragments >= 2 && snapshots >= 2 {
			return stop
		}
		return nil
	})
	r.Close()
	var exit *exec.ExitError
	waitErr := cmd.Wait()
	if readErr != stop || !errors.As(waitErr, &exit) || exit.ExitCode() != consumerClosedStatus {
		t.Fatalf("launcher stream did not advance and close correctly: init=%d fragments=%d snapshots=%d; read=%v wait=%v", init, fragments, snapshots, readErr, waitErr)
	}
}

type hubFeed struct {
	hub *ingest.Hub
	gen uint64
}

func (w hubFeed) Write(p []byte) (int, error) {
	if err := w.hub.Feed(w.gen, p); err != nil {
		return 0, err
	}
	return len(p), nil
}
