package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Run with ZEROHOME_TEST_MEDIAMTX=/opt/mediamtx/mediamtx go test -count=1 \
// ./internal/media/ingest -run '^TestRunRTSPGenerationIntegration$'.
// Requires FFmpeg with libx264 on PATH.
func TestRunRTSPGenerationIntegration(t *testing.T) {
	mediamtx := os.Getenv("ZEROHOME_TEST_MEDIAMTX")
	if mediamtx == "" {
		t.Skip("set ZEROHOME_TEST_MEDIAMTX to the absolute path of a MediaMTX test binary")
	}
	if !filepath.IsAbs(mediamtx) {
		t.Fatal("ZEROHOME_TEST_MEDIAMTX must name an absolute executable path")
	}
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Fatalf("RTSP fixture requires ffmpeg on PATH: %v", err)
	}
	dir := t.TempDir()
	// The deadline covers starting two native binaries as well as media.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	// Hold an OS-assigned port until MediaMTX is ready to start. Since the
	// server must bind it itself, require its own successful bind message
	// before connecting; another process winning the port race fails the test.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	addr := listener.Addr().String()
	const path = "synthetic"
	config := filepath.Join(dir, "mediamtx.yml")
	if err := os.WriteFile(config, []byte(fmt.Sprintf(`logLevel: info
logDestinations: [stdout]
api: no
metrics: no
pprof: no
playback: no
rtmp: no
hls: no
webrtc: no
srt: no
rtsp: yes
rtspEncryption: "no"
rtspTransports: [tcp]
rtspAddress: %s
paths:
  %s:
    source: publisher
    record: no
`, addr, path)), 0600); err != nil {
		t.Fatal(err)
	}

	serverCmd := exec.CommandContext(ctx, mediamtx, config)
	serverCmd.Dir = dir
	// Discard inherited config overrides (including MTX_* and legacy RTSP_*).
	serverCmd.Env = []string{}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	server := startRTSPFixture(t, serverCmd)
	server.waitForLog(t, ctx, "listener opened on "+addr, nil)

	url := "rtsp://" + addr + "/" + path
	publisherCmd := exec.CommandContext(ctx, ffmpeg,
		"-hide_banner", "-nostdin", "-loglevel", "warning",
		"-re", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=10",
		"-an", "-c:v", "libx264", "-threads", "1", "-preset", "ultrafast", "-tune", "zerolatency",
		"-g", "10", "-f", "rtsp", "-rtsp_transport", "tcp", url)
	publisherCmd.Dir = dir
	// The fixture needs no ambient environment (in particular, no FFREPORT).
	publisherCmd.Env = []string{}
	publisher := startRTSPFixture(t, publisherCmd)
	server.waitForLog(t, ctx, "is publishing to path '"+path+"'", publisher)

	hub := New(0, 0)
	generation := hub.Reset(nil)
	sub := hub.Subscribe(false)
	defer sub.Close()
	ingestCtx, stopIngest := context.WithCancel(ctx)
	var ingestErr error
	ingestDone := make(chan struct{})
	go func() {
		defer close(ingestDone)
		ingestErr = RunRTSPGeneration(ingestCtx, hub, generation, url)
	}()
	t.Cleanup(func() {
		stopIngest()
		<-ingestDone // The runner returns after reaping its FFmpeg child.
	})

	next := func(want string) []byte {
		t.Helper()
		segment, err := sub.Next(ctx)
		if err != nil {
			t.Fatalf("waiting for %s: %v", want, err)
		}
		return segment
	}
	assertRTSPBoxes(t, next("initialization segment"), "ftyp", "moov")
	for range 2 {
		assertRTSPBoxes(t, next("media fragment"), "moof", "mdat")
	}

	stopIngest()
	<-ingestDone
	if !errors.Is(ingestErr, context.Canceled) {
		t.Fatalf("ingest did not return context cancellation: %v", ingestErr)
	}
	if got := hub.Viewers(); got != 0 {
		t.Fatalf("ingest left %d subscribers attached", got)
	}
}

// These small FFmpeg fixtures use 32-bit box sizes. Check both the box types
// and declared lengths so an incomplete payload cannot pass.
func assertRTSPBoxes(t *testing.T, data []byte, kinds ...string) {
	t.Helper()
	for _, kind := range kinds {
		if len(data) < 8 || string(data[4:8]) != kind {
			t.Fatalf("expected %s box, got %x", kind, data[:min(8, len(data))])
		}
		size := binary.BigEndian.Uint32(data[:4])
		if size <= 8 || uint64(size) > uint64(len(data)) {
			t.Fatalf("invalid %s box size %d with %d bytes remaining", kind, size, len(data))
		}
		data = data[size:]
	}
	if len(data) != 0 {
		t.Fatalf("unexpected %d bytes after %v", len(data), kinds)
	}
}

type rtspFixtureProcess struct {
	mu   sync.Mutex
	log  bytes.Buffer
	done chan struct{}
	err  error // Read only after done is closed.
}

func startRTSPFixture(t *testing.T, cmd *exec.Cmd) *rtspFixtureProcess {
	t.Helper()
	p := &rtspFixtureProcess{done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = p, p
	cmd.WaitDelay = 2 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s: %v", filepath.Base(cmd.Path), err)
	}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("stopping %s: %v", filepath.Base(cmd.Path), err)
		}
		<-p.done
		if t.Failed() {
			t.Logf("%s output:\n%s", filepath.Base(cmd.Path), p.output())
		}
	})
	return p
}

func (p *rtspFixtureProcess) Write(data []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log.Write(data)
}

func (p *rtspFixtureProcess) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log.String()
}

func (p *rtspFixtureProcess) waitForLog(t *testing.T, ctx context.Context, marker string, publisher *rtspFixtureProcess) {
	t.Helper()
	var publisherDone <-chan struct{}
	if publisher != nil {
		publisherDone = publisher.done
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if strings.Contains(p.output(), marker) {
			return
		}
		select {
		case <-p.done:
			t.Fatalf("MediaMTX exited before %q: %v", marker, p.err)
		case <-publisherDone:
			t.Fatalf("FFmpeg publisher exited before %q: %v", marker, publisher.err)
		case <-ctx.Done():
			t.Fatalf("waiting for MediaMTX message %q: %v", marker, ctx.Err())
		case <-ticker.C:
		}
	}
}
