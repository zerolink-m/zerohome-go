package hls

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "-hide_banner" {
		switch os.Getenv("ZEROHOME_TEST_HLS_CHILD") {
		case "exit":
			os.Exit(17)
		case "ignore-term":
			signal.Ignore(syscall.SIGTERM)
			if err := os.WriteFile("child-ready", nil, 0600); err != nil {
				os.Exit(18)
			}
			for {
				time.Sleep(time.Hour)
			}
		}
	}
	os.Exit(m.Run())
}

func TestProcessStartFailure(t *testing.T) {
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	timeline, _ := New(2, 3)
	hub := ingest.New(0, 0)
	if _, err := StartProcess(t.Context(), timeline, hub, ProcessOptions{Binary: filepath.Join(scratch, "missing-ffmpeg")}); !errors.Is(err, ErrProcessStart) {
		t.Fatalf("expected start failure, got %v", err)
	}
	entries, err := os.ReadDir(scratch)
	if err != nil || len(entries) != 0 || hub.Viewers() != 0 {
		t.Fatalf("leaked scratch files or subscription: %v, %v, viewers=%d", entries, err, hub.Viewers())
	}
	run, err := timeline.Start()
	if err != nil {
		t.Fatalf("timeline not released: %v", err)
	}
	run.Stop()
}

func TestProcessChildExit(t *testing.T) {
	p, timeline, hub := startProcessTestChild(t, "exit", time.Second)
	if err := waitProcessReady(t, p); !errors.Is(err, ErrProcessExit) || !strings.Contains(err.Error(), "status 17") {
		t.Fatalf("unexpected startup result: %v", err)
	}
	assertProcessClean(t, p, timeline, hub)
}

func TestProcessReadyTimeout(t *testing.T) {
	p, timeline, hub := startProcessTestChild(t, "ignore-term", 300*time.Millisecond)
	if err := waitProcessReady(t, p); !errors.Is(err, ErrReadyTimeout) {
		t.Fatalf("expected ready timeout, got %v", err)
	}
	assertProcessClean(t, p, timeline, hub)
}

func TestProcessCancellationWhileChildDoesNotRead(t *testing.T) {
	p, timeline, hub := startProcessTestChild(t, "ignore-term", 10*time.Second)
	waitProcessCondition(t, p, func() bool {
		_, err := os.Stat(filepath.Join(p.dir, "child-ready"))
		return err == nil
	})
	generation := uint64(0) // initial generation; do not reset this subscription
	if err := hub.FeedRemote(generation, make([]byte, 1<<20), nil); err != nil {
		t.Fatal(err)
	}
	// Let the pipe fill: this child never reads stdin and ignores SIGTERM.
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	p.cancel()
	if _, err := StartProcess(t.Context(), timeline, hub, ProcessOptions{}); !errors.Is(err, ErrActive) {
		t.Fatalf("timeline released before child was reaped: %v", err)
	}
	if err := waitProcessReady(t, p); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if elapsed := time.Since(start); elapsed < processGrace/2 || elapsed > processGrace+3*time.Second {
		t.Fatalf("expected forced kill after grace period, took %s", elapsed)
	}
	assertProcessClean(t, p, timeline, hub)
}

func TestProcessResetInterruptsBlockedFeeder(t *testing.T) {
	p, timeline, hub := startProcessTestChild(t, "ignore-term", 15*time.Second)
	waitProcessCondition(t, p, func() bool {
		_, err := os.Stat(filepath.Join(p.dir, "child-ready"))
		return err == nil
	})
	if err := hub.FeedRemote(0, make([]byte, 1<<20), nil); err != nil {
		t.Fatal(err)
	}
	// The child never reads; queued input must not delay reset until the
	// ten-second write deadline. Preserve the source's terminal reason.
	time.Sleep(50 * time.Millisecond)
	loss := errors.New("synthetic loss")
	hub.Reset(loss)
	select {
	case <-p.Done():
		if err := p.Wait(); !errors.Is(err, ErrProcessInput) || !errors.Is(err, loss) {
			t.Fatalf("reset: %v", err)
		}
	case <-time.After(processGrace + 3*time.Second):
		t.Fatal("reset did not interrupt blocked input")
	}
	assertProcessClean(t, p, timeline, hub)
}

func startProcessTestChild(t *testing.T, mode string, timeout time.Duration) (*Process, *Timeline, *ingest.Hub) {
	t.Helper()
	t.Setenv("ZEROHOME_TEST_HLS_CHILD", mode)
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	timeline, _ := New(2, 3)
	hub := ingest.New(0, 0)
	p := startScratchProcess(t, timeline, hub, ProcessOptions{Binary: binary, ReadyTimeout: timeout})
	return p, timeline, hub
}

func startScratchProcess(t *testing.T, timeline *Timeline, hub *ingest.Hub, opts ProcessOptions) *Process {
	t.Helper()
	p, err := StartProcess(t.Context(), timeline, hub, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.cancel()
		select {
		case <-p.Done():
		case <-time.After(5 * time.Second):
			t.Error("FFmpeg did not stop")
		}
	})
	return p
}

func waitProcessReady(t *testing.T, p *Process) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return p.WaitReady(ctx)
}

func assertProcessClean(t *testing.T, p *Process, timeline *Timeline, hub *ingest.Hub) {
	t.Helper()
	select {
	case <-p.Done():
	default:
		t.Fatal("process is still running")
	}
	if timeline.Playlist() != "" || hub.Viewers() != 0 {
		t.Fatalf("run still visible after cleanup: playlist=%q viewers=%d", timeline.Playlist(), hub.Viewers())
	}
	if _, err := os.Stat(p.dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch directory still exists: %v", err)
	}
}

func waitProcessCondition(t *testing.T, p *Process, ok func() bool) {
	t.Helper()
	wait := time.NewTimer(5 * time.Second)
	defer wait.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for !ok() {
		select {
		case <-p.Done():
			t.Fatalf("early process exit: %v", p.Wait())
		case <-wait.C:
			t.Fatal("condition not reached in time")
		case <-tick.C:
		}
	}
}

func TestProcessRejectsIncompleteSnapshotAndSweepsSkippedFiles(t *testing.T) {
	timeline, _ := New(2, 3)
	run, _ := timeline.Start()
	defer run.Stop()
	p := &Process{run: run, dir: t.TempDir()}
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(p.dir, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []uint64{0, 1, 2} {
		write(run.segmentName(n), "finished")
	}
	write(run.segmentName(0)+".tmp", "unfinished")
	write(processPlaylist, fmt.Sprintf("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:2\n#EXTINF:1,\n%s\n#EXTINF:1,\n%s\n", run.segmentName(2), run.segmentName(3)))
	if _, err := p.publish(0); !errors.Is(err, ErrInvalidPlaylist) || timeline.Playlist() != "" {
		t.Fatalf("missing segment was accepted: %v", err)
	}
	write(run.segmentName(3), "finished")
	if next, err := p.publish(0); err != nil || next != 4 {
		t.Fatalf("expected snapshot to publish, got next=%d err=%v", next, err)
	}
	for _, n := range []uint64{0, 1} {
		if _, err := os.Stat(filepath.Join(p.dir, run.segmentName(n))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unobserved segment remains: %v", err)
		}
	}
	if _, err := os.Stat(filepath.Join(p.dir, run.segmentName(0)+".tmp")); err != nil {
		t.Fatalf("temporary segment was removed: %v", err)
	}
	if f, err := p.OpenSegment("./" + run.segmentName(2)); !errors.Is(err, os.ErrNotExist) {
		if f != nil {
			f.Close()
		}
		t.Fatalf("non-exact basename accepted: %v", err)
	}
	write(processPlaylist, fmt.Sprintf("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:4\n#EXTINF:1,\n%s\n#EXTINF:1,\n%s\n", run.segmentName(4), run.segmentName(5)))
	write(run.segmentName(4), "finished")
	write(run.segmentName(5), "finished")
	if next, err := p.publish(4); err != nil || next != 6 {
		t.Fatalf("could not advance snapshot: next=%d err=%v", next, err)
	}
	if _, err := os.Stat(filepath.Join(p.dir, run.segmentName(2))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("evicted segment remains: %v", err)
	}
	if !timeline.HasSegment(run.segmentName(3)) || !timeline.HasSegment(run.segmentName(5)) {
		t.Fatal("retained segment is not visible")
	}
}

// Like ingest's integration test, this is opt-in. The scratch runner itself
// needs FFmpeg with libx264; no deployed services or camera URLs are used.
func TestProcessFFmpegSynthetic(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg")
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=30", "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000",
		"-t", "8", "-threads", "1", "-c:v", "libx264", "-g", "30", "-c:a", "aac", "-b:a", "64k",
		"-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("generate local fMP4: %v", err)
	}
	var splitter fmp4.Splitter
	chunks, err := splitter.Feed(data)
	init, ok := splitter.Init()
	if err != nil || !ok || len(chunks) < 8 {
		t.Fatalf("invalid fixture: init=%t chunks=%d err=%v", ok, len(chunks), err)
	}
	report := filepath.Join(t.TempDir(), "ffmpeg.log")
	t.Setenv("FFREPORT", "file="+report)
	timeline, _ := New(10, 12)
	hub := ingest.New(0, 0)
	generation := hub.Reset(nil)
	feed := func(data []byte) {
		t.Helper()
		if err := hub.Feed(generation, data); err != nil {
			t.Fatal(err)
		}
	}
	feed(init)
	feed(chunks[0]) // init and first fragment must come from Hub replay
	opts := ProcessOptions{Binary: ffmpeg, SegmentDuration: time.Second, StallTimeout: 2 * time.Second}
	p := startScratchProcess(t, timeline, hub, opts)
	for _, chunk := range chunks[1:] {
		feed(chunk)
	}
	if err := waitProcessReady(t, p); err != nil {
		t.Fatalf("no live playlist from real FFmpeg: %v", err)
	}
	waitProcessCondition(t, p, func() bool { return timeline.HasSegment(p.run.segmentName(2)) })
	text := timeline.Playlist()
	if !strings.Contains(text, "#EXT-X-PROGRAM-DATE-TIME:") || strings.Contains(text, "#EXT-X-ENDLIST") {
		t.Fatalf("expected live playlist with program date time: %q", text)
	}
	firstName := p.run.segmentName(0)
	file, err := p.OpenSegment(firstName)
	if err != nil {
		t.Fatal(err)
	}
	var packet [188]byte
	_, err = io.ReadFull(file, packet[:])
	file.Close()
	if err != nil || packet[0] != 0x47 {
		t.Fatalf("not an MPEG-TS packet: %v", err)
	}
	select {
	case <-p.Done():
		if err := p.Wait(); !errors.Is(err, ErrProcessStall) {
			t.Fatalf("expected stall after no further input, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stall watchdog did not stop FFmpeg")
	}
	assertProcessClean(t, p, timeline, hub)

	generation = hub.Reset(nil)
	feed(init)
	feed(chunks[0])
	second := startScratchProcess(t, timeline, hub, opts)
	for _, chunk := range chunks[1:] {
		feed(chunk)
	}
	if err := waitProcessReady(t, second); err != nil {
		t.Fatal(err)
	}
	if second.run.StartSequence() < 3 || !strings.Contains(timeline.Playlist(), "#EXT-X-DISCONTINUITY\n") {
		t.Fatalf("restart lost continuity: %q", timeline.Playlist())
	}
	if file, err := second.OpenSegment(firstName); !errors.Is(err, os.ErrNotExist) {
		if file != nil {
			file.Close()
		}
		t.Fatalf("old segment is visible after restart: %v", err)
	}
	reset := errors.New("test: ingest generation ended")
	hub.Reset(reset)
	select {
	case <-second.Done():
		if err := second.Wait(); !errors.Is(err, ErrProcessInput) || !errors.Is(err, reset) {
			t.Fatalf("expected input reset, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("input reset did not stop FFmpeg")
	}
	assertProcessClean(t, second, timeline, hub)
	if _, err := os.Stat(report); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("inherited FFREPORT was not suppressed")
	}
}
