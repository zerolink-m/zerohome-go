package camerasnapshot

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
)

func synthetic(t *testing.T) ([]byte, []byte) {
	t.Helper()
	for _, path := range []string{ffmpeg, prlimit} {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			t.Skipf("missing %s", path)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, ffmpeg, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=1600x900:rate=5",
		"-frames:v", "3", "-c:v", "libx264", "-threads", "1", "-preset", "ultrafast",
		"-movflags", "empty_moov+frag_keyframe+default_base_moof", "-f", "mp4", "pipe:1")
	cmd.Env = []string{"LC_ALL=C"}
	data, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var s fmp4.Splitter
	parts, err := s.Feed(data)
	init, ok := s.Init()
	if err != nil || !ok || len(parts) == 0 {
		t.Fatalf("split synthetic stream: %v", err)
	}
	return init, parts[0]
}

func TestExtract(t *testing.T) {
	t.Setenv("PATH", "")
	init, fragment := synthetic(t)
	var dst bytes.Buffer
	if err := Extract(t.Context(), io.MultiReader(bytes.NewReader(init), bytes.NewReader(fragment)), &dst); err != nil {
		t.Fatal(err)
	}
	img, err := jpeg.Decode(bytes.NewReader(dst.Bytes()))
	if err != nil || img.Bounds() != image.Rect(0, 0, 1280, 720) || bytes.Count(dst.Bytes(), []byte{0xff, 0xd9}) != 1 {
		t.Fatalf("expected one scaled JPEG, got %d bytes: %v", dst.Len(), err)
	}
	dst.Reset()
	if err := Extract(t.Context(), bytes.NewReader(init), &dst); !errors.Is(err, errDecode) || dst.Len() != 0 {
		t.Fatalf("init without frame: %v, %d bytes", err, dst.Len())
	}
}

type cancelOnRead struct{ cancel context.CancelFunc }

func (r cancelOnRead) Read([]byte) (int, error) {
	r.cancel() // os/exec starts the stdin copier only after launching the child.
	return 0, io.EOF
}

func TestCancelAfterLaunch(t *testing.T) {
	if _, err := os.Stat(prlimit); os.IsNotExist(err) {
		t.Skip("missing prlimit")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if data, err := decode(ctx, cancelOnRead{cancel}); !errors.Is(err, context.Canceled) || len(data) != 0 {
		t.Fatalf("cancellation: %v, %d bytes", err, len(data))
	}
}

func TestBounds(t *testing.T) {
	var dst bytes.Buffer
	if err := Extract(t.Context(), bytes.NewReader(make([]byte, maxInput+1)), &dst); !errors.Is(err, errDecode) || dst.Len() != 0 {
		t.Fatalf("input overflow: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out := output{cancel: cancel}
	if _, err := out.Write(make([]byte, maxJPEG)); err != nil {
		t.Fatal(err)
	}
	if n, err := out.Write([]byte{1}); n != 0 || err == nil || ctx.Err() == nil {
		t.Fatal("output overflow did not cancel")
	}
	for _, size := range []image.Point{{1281, 1}, {1, 1281}, {32, 32}} {
		dst.Reset()
		if err := jpeg.Encode(&dst, image.NewGray(image.Rectangle{Max: size}), nil); err != nil {
			t.Fatal(err)
		}
		if validJPEG(dst.Bytes()) != (size.X == 32) || validJPEG(dst.Bytes()[:dst.Len()-2]) || validJPEG(bytes.Repeat(dst.Bytes(), 2)) {
			t.Fatalf("invalid image validation for %v", size)
		}
	}
}
