package stagingpipe

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/hls"
)

// Check the staging codec against locally generated FFmpeg output; this is
// format compatibility, not the supervised CLI gate or offline decode check.
func TestFFmpegCompatibility(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	source := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=160x90:rate=5", "-t", "4", "-an", "-threads", "1", "-c:v", "libx264", "-g", "5"}
	run := func(dir string, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(ctx, "ffmpeg", append(append([]string(nil), source...), args...)...)
		cmd.Dir = dir
		b, err := cmd.Output()
		if err != nil {
			t.Fatalf("ffmpeg: %v", err)
		}
		return b
	}
	mp4 := run("", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1")
	var splitter fmp4.Splitter
	chunks, err := splitter.Feed(mp4)
	if err != nil {
		t.Fatal(err)
	}
	init, ok := splitter.Init()
	if !ok {
		t.Fatal("missing fMP4 init")
	}
	var b bytes.Buffer
	w := NewWriter(&b)
	if err := w.Write(Record{Kind: Init, MP4: init}); err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, chunk := range chunks {
		if len(chunk) >= 8 && string(chunk[4:8]) == "mfra" {
			continue // end-of-file index, not a live fragment
		}
		if err := w.Write(Record{Kind: Fragment, MP4: chunk}); err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n < 2 {
		t.Fatal("too few fMP4 fragments")
	}
	window, err := hls.New(3, 5)
	if err != nil {
		t.Fatal(err)
	}
	local, err := window.Start()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	run(dir, "-f", "hls", "-hls_time", "1", "-hls_list_size", "3", "-hls_flags", "program_date_time+temp_file+omit_endlist", "-hls_segment_filename", local.SegmentPattern(), "playlist.m3u8")
	text, err := os.ReadFile(filepath.Join(dir, "playlist.m3u8"))
	if err != nil {
		t.Fatal(err)
	}
	snap := &Snapshot{Playlist: string(text)}
	for line := range strings.SplitSeq(snap.Playlist, "\n") {
		if strings.HasPrefix(line, "seg_") {
			data, err := os.ReadFile(filepath.Join(dir, filepath.Base(line)))
			if err != nil {
				t.Fatal(err)
			}
			snap.Assets = append(snap.Assets, Asset{Name: line, TS: data})
		}
	}
	if err := w.Write(Record{Kind: HLS, Snapshot: snap}); err != nil {
		t.Fatal(err)
	}
	r := NewReader(&b)
	for range n + 2 {
		if _, err := r.Next(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("expected pipe EOF, got %v", err)
	}
}
