package workerpipe

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func testPipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	if err := r.SetReadDeadline(time.Now().Add(12 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return r, w
}

func TestRejectStaleGeneration(t *testing.T) {
	hub := ingest.New(0, 0)
	old := hub.Reset(nil)
	current := hub.Reset(nil)
	if err := hub.FeedRemote(current, []byte("replacement"), nil); err != nil {
		t.Fatal(err)
	}
	r, w := testPipe(t)
	err := Produce(t.Context(), w, 7, store.CameraStreamSource{Address: "synthetic"}, hub, old)
	if !errors.Is(err, ingest.ErrStaleProducer) || hub.Viewers() != 0 {
		t.Fatalf("stale start: %v, viewers=%d", err, hub.Viewers())
	}
	if data, err := io.ReadAll(r); err != nil || len(data) != 0 {
		t.Fatalf("expected empty closed pipe, got %d bytes, %v", len(data), err)
	}
}

func TestResetFencesQueuedWriteBeforeCancellation(t *testing.T) {
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	sub := hub.Subscribe(false)
	defer sub.Close()
	if err := hub.FeedRemote(gen, []byte("queued"), nil); err != nil {
		t.Fatal(err)
	}
	hub.Reset(nil)
	data, err := sub.Next(t.Context())
	if err != nil || len(data) == 0 {
		t.Fatalf("expected queued data: %v", err)
	}
	r, w := testPipe(t)
	p := livePipe{WritePipe: w, ctx: t.Context(), sub: sub}
	n, err := p.Write(data)
	w.Close()
	if n != 0 || !errors.Is(err, ErrEnded) {
		t.Fatalf("queued write: %d, %v", n, err)
	}
	if data, err := io.ReadAll(r); err != nil || len(data) != 0 {
		t.Fatalf("unexpected stale bytes: %d, %v", len(data), err)
	}
}

func TestProduceSynthetic(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg")
	}
	t.Setenv("FFREPORT", "")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=30", "-t", "8", "-threads", "1",
		"-c:v", "libx264", "-g", "30", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	cmd.Dir = t.TempDir()
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var split fmp4.Splitter
	chunks, err := split.Feed(data)
	init, ok := split.Init()
	if err != nil || !ok || len(chunks) != 8 {
		t.Fatalf("synthetic fMP4: chunks=%d, %v", len(chunks), err)
	}
	src := store.CameraStreamSource{Address: "synthetic", Port: 554, Path: "/test", Username: "user", Password: "test-only"}
	for _, mode := range []string{"reset", "blocked-cancel", "blocked-reset", "blocked-timeout"} {
		t.Run(mode, func(t *testing.T) {
			ctx, stop := context.WithCancel(ctx)
			defer stop()
			scratch := t.TempDir()
			t.Setenv("TMPDIR", scratch)
			hub := ingest.New(0, 0)
			gen := hub.Reset(nil)
			r, w := testPipe(t)
			done := make(chan error, 1)
			go func() { done <- Produce(ctx, w, 7, src, hub, gen) }()
			for hub.Viewers() != 2 {
				select {
				case err := <-done:
					t.Fatalf("early exit: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			if err := hub.Feed(gen, data); err != nil {
				t.Fatal(err)
			}
			var header Header
			want, _ := EncodeHeader(7, src)
			if _, err := io.ReadFull(r, header[:]); err != nil || header != want {
				t.Fatalf("source binding mismatch: %v", err)
			}
			wantErr := ErrEnded
			switch mode {
			case "blocked-cancel":
				stop()
				wantErr = context.Canceled
			case "blocked-reset":
				hub.Reset(nil)
			case "blocked-timeout":
				wantErr = os.ErrDeadlineExceeded
			case "reset":
				reader := stagingpipe.NewReader(r)
				rec, err := reader.Next()
				if err != nil || rec.Kind != stagingpipe.Init || !bytes.Equal(rec.MP4, init) {
					t.Fatalf("init: %v", err)
				}
				var count int
				var complete bool
				for count < len(chunks) || !complete {
					rec, err := reader.Next()
					if err != nil {
						t.Fatal(err)
					}
					switch rec.Kind {
					case stagingpipe.Fragment:
						if count >= len(chunks) || !bytes.Equal(rec.MP4, chunks[count]) {
							t.Fatalf("unexpected fragment %d", count)
						}
						count++
					case stagingpipe.HLS:
						complete = len(rec.Snapshot.Assets) == stagingpipe.MaxAssets
					}
				}
				replacement := hub.Reset(errors.New("synthetic loss"))
				if err := hub.Feed(replacement, data); err != nil {
					t.Fatal(err)
				}
				if rest, err := io.ReadAll(r); err != nil || len(rest) != 0 {
					t.Fatalf("expected EOF without stale media: %d bytes, %v", len(rest), err)
				}
			}
			select {
			case err := <-done:
				if !errors.Is(err, wantErr) {
					t.Fatalf("got %v, want %v", err, wantErr)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("worker did not reap")
			}
			entries, err := os.ReadDir(scratch)
			if err != nil || len(entries) != 0 || hub.Viewers() != 0 {
				t.Fatalf("cleanup: files=%d viewers=%d err=%v", len(entries), hub.Viewers(), err)
			}
		})
	}
}
