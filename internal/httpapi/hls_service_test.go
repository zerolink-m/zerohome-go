package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

// Stand in for FFmpeg's output protocol. The helper uses no media tools or
// network and publishes only when the test sends a line down the ingest pipe.
const scratchHLSChild = `#!/bin/sh
set -eu
while [ "$#" -gt 0 ]; do
    case "$1" in
        -start_number) seq=$2; shift ;;
        -hls_segment_filename) pattern=$2; shift ;;
    esac
    shift
done
if [ "${ZEROHOME_TEST_HLS_FRAMED:-}" = 1 ]; then
    # The previous child's scratch directory must be gone before launch.
    set -- ../*
    [ "$#" = 1 ] || touch ../overlap
    # Skip synthetic ftyp, moof and mdat headers, leaving the generation marker.
    dd bs=1 count=24 of=/dev/null 2>/dev/null
fi
while IFS= read -r line; do
    case "$line" in
        publish) payload=0123456789 ;;
        generation-*) payload=$line ;;
        *) exit 17 ;;
    esac
    name=$(printf "$pattern" "$seq")
    printf '%s' "$payload" > "$name"
    printf '#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:%s\n#EXTINF:1,\n%s\n' "$seq" "$name" > playlist.tmp
    /bin/mv playlist.tmp playlist.m3u8
    seq=$((seq + 1))
done
`

func TestScratchHLSServicePublishesAndRestarts(t *testing.T) {
	svc, scratch := scratchHLSFixture(t, t.Context())
	ctx := t.Context()
	const id int64 = 42
	if _, err := svc.Playlist(ctx, id); !errors.Is(err, store.ErrCameraNotFound) {
		t.Fatalf("unmanaged playlist: %v", err)
	}
	if _, err := svc.OpenSegment(ctx, id, "seg_0.ts"); !errors.Is(err, store.ErrCameraNotFound) {
		t.Fatalf("unmanaged segment: %v", err)
	}
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	process, err := svc.Start(id, hub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Start(id, hub); !errors.Is(err, hls.ErrActive) {
		t.Fatalf("duplicate start: %v", err)
	}
	if _, err := svc.Playlist(ctx, id); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("playlist before publication: %v", err)
	}
	requestCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := svc.Playlist(requestCtx, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled playlist request: %v", err)
	}
	// Use synthetic bytes on the in-memory hub, not an actual relay.
	if err := hub.FeedRemote(gen, []byte("publish\n"), nil); err != nil {
		t.Fatal(err)
	}
	waitScratchHLSReady(t, process)
	body, err := svc.Playlist(ctx, id)
	if err != nil || !strings.Contains(body, "#EXT-X-MEDIA-SEQUENCE:0\n") {
		t.Fatalf("first playlist: %q, %v", body, err)
	}
	name := scratchHLSSegmentName(t, body)
	if _, err := svc.OpenSegment(requestCtx, id, name); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled segment request: %v", err)
	}
	for _, alias := range []string{"./" + name, "../" + name, `dir\` + name, "%2e/" + name, name + ".tmp", "seg_0.ts"} {
		assertScratchHLSSegmentMissing(t, svc, id, alias)
	}

	segment, err := svc.OpenSegment(ctx, id, name)
	if err != nil {
		t.Fatal(err)
	}
	defer segment.File.Close()
	if segment.Size != 10 || segment.LastModified.IsZero() || len(segment.ETag) != 66 || segment.ETag[0] != '"' || segment.ETag[65] != '"' {
		t.Fatalf("invalid segment metadata: %+v", segment)
	}
	// Exercise the real HTTP adapter in memory without activating a listener.
	s := localHLSTestServer(t, &localHLSTestRepo{}, svc)
	w := httptest.NewRecorder()
	r := localHLSTestRequest(http.MethodGet, localHLSTestBase+name, localHLSTestSession)
	r.Header.Set("Range", "bytes=2-4")
	r.Header.Set("If-Range", segment.ETag)
	s.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Body.String() != "234" || w.Header().Get("ETag") != segment.ETag || w.Header().Get("Last-Modified") != segment.LastModified.Format(http.TimeFormat) {
		t.Fatalf("range response: status=%d headers=%v body=%q", w.Code, w.Header(), w.Body.String())
	}

	// A published name must not authorize a symlink, hard link, FIFO, or dir
	// substituted afterward. The original descriptor still pins its inode.
	dirs, err := os.ReadDir(scratch)
	if err != nil || len(dirs) != 1 || !dirs[0].IsDir() {
		t.Fatalf("expected one process scratch directory: %v, %v", dirs, err)
	}
	path := filepath.Join(scratch, dirs[0].Name(), name)
	decoy := filepath.Join(t.TempDir(), "decoy.ts")
	if err := os.WriteFile(decoy, []byte("decoy"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, substitute := range []func() error{
		func() error { return os.Symlink(decoy, path) },
		func() error { return os.Link(decoy, path) },
		func() error { return unix.Mkfifo(path, 0600) },
		func() error { return os.Mkdir(path, 0700) },
	} {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := substitute(); err != nil {
			t.Fatal(err)
		}
		assertScratchHLSSegmentMissing(t, svc, id, name)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	assertScratchHLSSegmentMissing(t, svc, id, name)

	if err := svc.Stop(id); !errors.Is(err, context.Canceled) {
		t.Fatalf("stop: %v", err)
	}
	assertScratchHLSClean(t, scratch, hub)
	if _, err := svc.Playlist(ctx, id); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("playlist after stop: %v", err)
	}
	data := make([]byte, segment.Size)
	if _, err := segment.File.ReadAt(data, 0); err != nil || string(data) != "0123456789" {
		t.Fatalf("owned descriptor not readable after cleanup: %q, %v", data, err)
	}

	process, err = svc.Start(id, hub) // replay the same synthetic init
	if err != nil {
		t.Fatal(err)
	}
	waitScratchHLSReady(t, process)
	body, err = svc.Playlist(ctx, id)
	if err != nil || !strings.Contains(body, "#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-DISCONTINUITY\n") || scratchHLSSegmentName(t, body) == name {
		t.Fatalf("restart did not preserve timeline continuity: %q, %v", body, err)
	}
	assertScratchHLSSegmentMissing(t, svc, id, name)
	svc.Close()
	assertScratchHLSClean(t, scratch, hub)
}

func TestScratchHLSFollowsLatestGeneration(t *testing.T) {
	ctx := t.Context()
	svc, scratch := scratchHLSFixture(t, ctx)
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	if err := hub.FeedRemote(gen, []byte("publish\n"), nil); err != nil {
		t.Fatal(err)
	}
	supervisor, err := svc.Start(42, hub)
	if err != nil {
		t.Fatal(err)
	}
	waitScratchHLSReady(t, supervisor)
	old, err := svc.Playlist(ctx, 42)
	if err != nil {
		t.Fatal(err)
	}
	name := scratchHLSSegmentName(t, old)

	// Reset must fence reads synchronously, even before the feeder or child exits.
	hub.Reset(errors.New("synthetic loss"))
	if _, err := svc.Playlist(ctx, 42); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("stale playlist: %v", err)
	}
	assertScratchHLSSegmentMissing(t, svc, 42, name)
	if _, err := svc.Start(42, hub); !errors.Is(err, hls.ErrActive) {
		t.Fatalf("lost supervisor ownership: %v", err)
	}
	wait, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := supervisor.WaitReady(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("readiness during loss: %v", err)
	}
	assertScratchHLSClean(t, scratch, hub)

	// Skip an empty generation. A fresh subscription must replay the new init.
	gen = hub.Reset(nil)
	if err := hub.FeedRemote(gen, []byte("publish\n"), nil); err != nil {
		t.Fatal(err)
	}
	waitScratchHLSReady(t, supervisor)
	body, err := svc.Playlist(ctx, 42)
	if err != nil || !strings.Contains(body, "#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-DISCONTINUITY\n") || strings.Contains(body, name) {
		t.Fatalf("replacement playlist: %q, %v", body, err)
	}
	assertScratchHLSSegmentMissing(t, svc, 42, name)
	segment, err := svc.OpenSegment(ctx, 42, scratchHLSSegmentName(t, body))
	if err != nil {
		t.Fatal(err)
	}
	segment.File.Close()
	if hub.Viewers() != 1 {
		t.Fatalf("unexpected subscriptions: %d", hub.Viewers())
	}
	hub.Reset(nil)
	if err := svc.Stop(42); !errors.Is(err, context.Canceled) {
		t.Fatalf("stop during loss: %v", err)
	}
	assertScratchHLSClean(t, scratch, hub)
}

func TestScratchHLSSupervisedIngest(t *testing.T) {
	t.Setenv("ZEROHOME_TEST_HLS_FRAMED", "1")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	svc, scratch := scratchHLSFixture(t, ctx)
	const id = 42
	type run struct {
		ctx context.Context
		hub *ingest.Hub
		gen uint64
	}
	started := make(chan run)
	loss := make(chan struct{})
	var active atomic.Int32
	manager, err := ingest.NewSupervisedManager(func(c context.Context, hub *ingest.Hub, gen uint64, _ string) error {
		if active.Add(1) != 1 {
			t.Error("overlapping ingest runners")
		}
		defer active.Add(-1)
		select {
		case started <- run{c, hub, gen}:
		case <-c.Done():
			return c.Err()
		}
		select {
		case <-loss:
			return ingest.ErrProcessExit
		case <-c.Done():
			return c.Err()
		}
	}, 1, 0, ingest.RestartPolicy{Initial: time.Millisecond, Max: time.Millisecond, Stable: time.Minute, MaxRetries: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Shutdown(ctx)
	viewer, err := manager.Attach(id, "synthetic")
	if err != nil {
		t.Fatal(err)
	}
	defer viewer.Close()
	next := func() run {
		t.Helper()
		select {
		case r := <-started:
			return r
		case <-ctx.Done():
			t.Fatal("ingest did not start")
			return run{}
		}
	}
	r := next()
	supervisor, err := svc.Start(id, r.hub)
	if err != nil {
		t.Fatal(err)
	}
	var stale string
	for seq := 0; seq < 3; seq++ {
		g := r.hub.Generation()
		if g.ID != r.gen {
			t.Fatalf("hub generation %d, runner %d", g.ID, r.gen)
		}
		// Use the local splitter and GOP replay, not FeedRemote or a manual Reset.
		marker := fmt.Sprintf("generation-%d", r.gen)
		boxes := []byte("\x00\x00\x00\x08ftyp\x00\x00\x00\x08moof\x00\x00\x00\x00mdat" + marker + "\n")
		boxes[19] = byte(len(boxes) - 16) // size of the small mdat box
		if err := r.hub.Feed(r.gen, boxes); err != nil {
			t.Fatal(err)
		}
		waitScratchHLSReady(t, supervisor)
		// The manager viewer is generation-bound; only HLS follows replacements.
		wantViewers := 1
		if seq == 0 {
			wantViewers++
		}
		if n := r.hub.Viewers(); n != wantViewers {
			t.Fatalf("generation %d: unexpected subscriptions: %d", r.gen, n)
		}
		body, err := svc.Playlist(ctx, id)
		want := fmt.Sprintf("#EXT-X-MEDIA-SEQUENCE:%d\n", seq)
		if seq > 1 {
			want += fmt.Sprintf("#EXT-X-DISCONTINUITY-SEQUENCE:%d\n", seq-1)
		}
		if seq > 0 {
			want += "#EXT-X-DISCONTINUITY\n"
			assertScratchHLSSegmentMissing(t, svc, id, stale)
		}
		if err != nil || !strings.Contains(body, want) {
			t.Fatalf("playlist %d: %q, %v", seq, body, err)
		}
		stale = scratchHLSSegmentName(t, body)
		segment, err := svc.OpenSegment(ctx, id, stale)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(io.NewSectionReader(segment.File, 0, segment.Size))
		segment.File.Close()
		if err != nil || string(data) != marker {
			t.Fatalf("expected %q, got %q, %v", marker, data, err)
		}
		switch seq {
		case 0:
			if !viewer.Restart() {
				t.Fatal("restart rejected")
			}
		case 1:
			if viewer.Restart() {
				t.Fatal("stale viewer restarted replacement")
			}
			select {
			case loss <- struct{}{}:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		case 2:
			if err := manager.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case <-g.Ended:
		case <-ctx.Done():
			t.Fatal("generation not retired")
		}
		if r.ctx.Err() != context.Canceled {
			t.Fatal("runner context not canceled")
		}
		if _, err := svc.Playlist(ctx, id); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("retired playlist: %v", err)
		}
		assertScratchHLSSegmentMissing(t, svc, id, stale)
		if _, err := svc.Start(id, r.hub); !errors.Is(err, hls.ErrActive) {
			t.Fatalf("supervisor ownership during loss: %v", err)
		}
		if seq < 2 {
			newRun := next()
			if newRun.hub != r.hub || newRun.gen != r.gen+1 {
				t.Fatal("expected next generation on same hub")
			}
			r = newRun
		}
	}
	if err := svc.Stop(id); !errors.Is(err, context.Canceled) {
		t.Fatalf("stop after ingest shutdown: %v", err)
	}
	assertScratchHLSClean(t, scratch, r.hub)
}

func TestScratchHLSServiceParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	svc, scratch := scratchHLSFixture(t, ctx)
	hubs := []*ingest.Hub{ingest.New(0, 0), ingest.New(0, 0)}
	var processes []*hls.Supervisor
	for i, hub := range hubs {
		if err := hub.FeedRemote(hub.Reset(nil), []byte("publish\n"), nil); err != nil {
			t.Fatal(err)
		}
		process, err := svc.Start(int64(i+1), hub)
		if err != nil {
			t.Fatal(err)
		}
		processes = append(processes, process)
		waitScratchHLSReady(t, process)
	}
	body, err := svc.Playlist(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	assertScratchHLSSegmentMissing(t, svc, 2, scratchHLSSegmentName(t, body))
	cancel()
	if _, err := svc.Start(3, ingest.New(0, 0)); !errors.Is(err, context.Canceled) {
		t.Fatalf("start after parent cancellation: %v", err)
	}
	if _, err := svc.Playlist(t.Context(), 1); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("lookup after parent cancellation: %v", err)
	}
	deadline := time.After(5 * time.Second)
	for _, process := range processes {
		select {
		case <-process.Done():
			if err := process.Wait(); !errors.Is(err, context.Canceled) {
				t.Fatalf("parent cancellation: %v", err)
			}
		case <-deadline:
			t.Fatal("parent cancellation did not stop the processes")
		}
	}
	svc.Close()
	assertScratchHLSClean(t, scratch, hubs...)
}

func TestScratchHLSServiceFailedStartAndChildExit(t *testing.T) {
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	hub := ingest.New(0, 0)
	svc := newScratchHLSService(t.Context(), 1, 1, hls.ProcessOptions{Binary: filepath.Join(scratch, "missing-child")})
	t.Cleanup(svc.Close)
	if _, err := svc.Start(42, hub); !errors.Is(err, hls.ErrProcessStart) {
		t.Fatalf("expected start failure, got %v", err)
	}
	assertScratchHLSClean(t, scratch, hub)
	if _, err := svc.Playlist(t.Context(), 42); !errors.Is(err, store.ErrCameraNotFound) {
		t.Fatalf("failed start registered a camera: %v", err)
	}

	svc, scratch = scratchHLSFixture(t, t.Context())
	gen := hub.Reset(nil)
	if err := hub.FeedRemote(gen, []byte("exit\n"), nil); err != nil {
		t.Fatal(err)
	}
	process, err := svc.Start(42, hub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := process.WaitReady(ctx); !errors.Is(err, hls.ErrProcessExit) {
		t.Fatalf("expected child exit, got %v", err)
	}
	assertScratchHLSClean(t, scratch, hub)
	if _, err := svc.Playlist(t.Context(), 42); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("playlist after child exit: %v", err)
	}
	// Each failed child consumes one sequence: first start plus three retries.
	if err := hub.FeedRemote(hub.Reset(nil), []byte("publish\n"), nil); err != nil {
		t.Fatal(err)
	}
	process, err = svc.Start(42, hub)
	if err != nil {
		t.Fatal(err)
	}
	waitScratchHLSReady(t, process)
	if body, err := svc.Playlist(ctx, 42); err != nil || !strings.Contains(body, "#EXT-X-MEDIA-SEQUENCE:4\n") {
		t.Fatalf("unexpected retry count: %q, %v", body, err)
	}
}

func scratchHLSOptions(t *testing.T) (hls.ProcessOptions, string) {
	t.Helper()
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	bin := filepath.Join(t.TempDir(), "hls-child")
	if err := os.WriteFile(bin, []byte(scratchHLSChild), 0700); err != nil {
		t.Fatal(err)
	}
	return hls.ProcessOptions{
		Binary: bin, ReadyTimeout: 5 * time.Second, StallTimeout: 15 * time.Second,
	}, scratch
}

func scratchHLSFixture(t *testing.T, parent context.Context) (*scratchHLSService, string) {
	t.Helper()
	opts, scratch := scratchHLSOptions(t)
	svc := newScratchHLSService(parent, 1, 2, opts)
	t.Cleanup(svc.Close)
	return svc, scratch
}

func waitScratchHLSReady(t *testing.T, process *hls.Supervisor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := process.WaitReady(ctx); err != nil {
		t.Fatalf("wait for scratch playlist: %v", err)
	}
}

func scratchHLSSegmentName(t *testing.T, body string) string {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if line != "" && line[0] != '#' {
			return line
		}
	}
	t.Fatalf("no segment in %q", body)
	return ""
}

func assertScratchHLSSegmentMissing(t *testing.T, svc *scratchHLSService, id int64, name string) {
	t.Helper()
	segment, err := svc.OpenSegment(t.Context(), id, name)
	if segment.File != nil {
		_ = segment.File.Close()
	}
	if !errors.Is(err, fs.ErrNotExist) || segment.File != nil {
		t.Fatalf("segment %q: expected missing, got %v", name, err)
	}
}

func assertScratchHLSClean(t *testing.T, scratch string, hubs ...*ingest.Hub) {
	t.Helper()
	entries, err := os.ReadDir(scratch)
	if err != nil || len(entries) != 0 {
		t.Fatalf("scratch directory not clean: %v, %v", entries, err)
	}
	for i, hub := range hubs {
		if n := hub.Viewers(); n != 0 {
			t.Errorf("hub %d still has %d subscriptions", i, n)
		}
	}
}
