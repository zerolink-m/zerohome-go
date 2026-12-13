package fmp4

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"
)

// The opt-in fixture uses a generated source; it requires neither a camera
// nor network access and makes no permanent recordings.
func TestFFmpegFragments(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=5", "-t", "3", "-an", "-threads", "1", "-c:v", "mpeg4", "-g", "5", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	var splitter Splitter
	var nFragments int
	buf := make([]byte, 113)
	for {
		n, err := stdout.Read(buf)
		if n > 0 {
			outputs, feedErr := splitter.Feed(buf[:n])
			if feedErr != nil {
				t.Fatal(feedErr)
			}
			for _, output := range outputs {
				first, ok := readBox(output)
				if !ok {
					t.Fatal("incomplete box")
				}
				if first.kind != "moof" {
					continue
				}
				second, ok := readBox(output[first.size:])
				if !ok || second.kind != "mdat" || first.size+second.size != len(output) {
					t.Fatal("moof not followed by a complete mdat")
				}
				nFragments++
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("ffmpeg: %v: %s", err, stderr.String())
	}
	init, ok := splitter.Init()
	first, ftyp := readBox(init)
	if !ok || !ftyp || first.kind != "ftyp" {
		t.Fatal("expected ftyp initialization")
	}
	second, moov := readBox(init[first.size:])
	if !moov || second.kind != "moov" || nFragments < 2 {
		t.Fatalf("missing moov or too few fragments: %d", nFragments)
	}
}
