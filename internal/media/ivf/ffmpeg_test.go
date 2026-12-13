package ivf

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"
)

func TestFFmpegVP8(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg (requires libvpx)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	const frames = 3
	cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=5", "-an", "-frames:v", strconv.Itoa(frames),
		"-threads", "1", "-c:v", "libvpx", "-f", "ivf", "pipe:1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("ffmpeg: %v: %s", err, stderr.String())
	}
	r, err := NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	h := r.Header()
	if h.Width != 128 || h.Height != 96 {
		t.Fatalf("dimensions = %dx%d, want 128x96", h.Width, h.Height)
	}
	for i := range frames {
		f, err := r.ReadFrame()
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if ticks, err := h.Ticks90k(f.Timestamp); err != nil || ticks != uint64(i)*18000 {
			t.Fatalf("frame %d: timestamp = %d ticks, error = %v", i, ticks, err)
		}
		if i == 0 && f.Data[0]&1 != 0 {
			t.Fatal("first VP8 frame is not a keyframe")
		}
	}
	if _, err := r.ReadFrame(); err != io.EOF {
		t.Fatalf("after %d frames: got %v, want EOF", frames, err)
	}
}
