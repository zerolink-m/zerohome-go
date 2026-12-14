// Package camerasnapshot provides an opt-in worker-side fMP4 snapshot decoder.
package camerasnapshot

import (
	"bytes"
	"context"
	"errors"
	"image/jpeg"
	"io"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
)

const (
	ffmpeg   = "/usr/bin/ffmpeg"
	prlimit  = "/usr/bin/prlimit"
	maxInput = fmp4.MaxInitBytes + fmp4.MaxFragmentBytes
	maxJPEG  = 2 << 20
)

var errDecode = errors.New("camera snapshot decode failed")

// Extract implements httpapi.CameraSnapshotExtractor. Supply the handler's
// in-memory init + sync fragment and nonblocking output buffer. The isolated
// Linux worker must provision trusted, immutable system binaries at the fixed
// paths above and deny network and sensitive filesystem access independently.
// FFmpeg options constrain media input; they are not an OS sandbox.
func Extract(ctx context.Context, src io.Reader, dst io.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Check the entire budget before launch: FFmpeg may close stdin as soon
	// as it sees the first frame, leaving oversized trailing input unread.
	input, err := io.ReadAll(io.LimitReader(src, maxInput+1))
	if err != nil || len(input) == 0 || len(input) > maxInput {
		return errDecode
	}
	data, err := decode(ctx, bytes.NewReader(input))
	if err != nil {
		return err
	}
	if !validJPEG(data) {
		return errDecode
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := dst.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

func decode(ctx context.Context, src io.Reader) ([]byte, error) {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	out := output{cancel: cancel}
	// prlimit execs FFmpeg in place. Bound total address space as well as
	// individual allocations, and never inherit loader or FFREPORT settings.
	p, err := procgroup.Start(run, procgroup.Options{
		Env: []string{"LC_ALL=C"}, Stdin: src, Stdout: &out, WaitDelay: 200 * time.Millisecond,
	}, prlimit, "--as=1073741824", "--cpu=4", "--core=0", "--", ffmpeg,
		"-nostdin", "-v", "error", "-xerror", "-max_alloc", "67108864", "-filter_threads", "1",
		"-protocol_whitelist", "pipe", "-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0",
		"-probesize", "32768", "-analyzeduration", "100000", "-max_streams", "8",
		"-threads", "1", "-max_pixels", "16777216", "-i", "pipe:0",
		"-map", "0:V:0", "-map_metadata", "-1", "-an", "-sn", "-dn", "-frames:v", "1",
		"-vf", "scale='min(1280,iw)':'min(1280,ih)':force_original_aspect_ratio=decrease",
		"-c:v", "mjpeg", "-threads:v", "1", "-q:v", "3", "-f", "image2pipe", "pipe:1")
	if err == nil {
		err = p.Wait()
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || run.Err() != nil {
		return nil, errDecode
	}
	return out.data.Bytes(), nil
}

type output struct {
	data   bytes.Buffer
	cancel context.CancelFunc
}

func (o *output) Write(b []byte) (int, error) {
	if len(b) > maxJPEG-o.data.Len() {
		o.cancel()
		return 0, errDecode
	}
	return o.data.Write(b)
}

func validJPEG(data []byte) bool {
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width < 1 || cfg.Height < 1 || cfg.Width > 1280 || cfg.Height > 1280 {
		return false
	}
	// The metadata-stripped MJPEG encoder emits a single end marker. Do
	// not rely on the reader offset: jpeg.Decode can buffer trailing bytes.
	if bytes.Index(data, []byte{0xff, 0xd9}) != len(data)-2 {
		return false
	}
	_, err = jpeg.Decode(bytes.NewReader(data))
	return err == nil
}
