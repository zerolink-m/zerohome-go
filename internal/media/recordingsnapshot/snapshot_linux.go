package recordingsnapshot

import (
	"bytes"
	"context"
	"errors"
	"image/jpeg"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
)

const (
	probeTimeout = 10 * time.Second
	grabTimeout  = 20 * time.Second
	maxPixels    = 16 << 20
)

func extract(ctx context.Context, cameraRoot, id string, seek float64) ([]byte, error) {
	source, err := recording.OpenFile(ctx, cameraRoot, cameraRoot, id)
	if err != nil {
		return nil, err
	}
	defer source.Close()
	if source.Size <= 0 {
		return nil, ErrInvalidVideo
	}
	if source.Size > MaxRecordingBytes {
		return nil, ErrInputSize
	}

	if err := probe(ctx, source); err != nil {
		return nil, err
	}
	data, err := grab(ctx, source, seek)
	if errors.Is(err, ErrNoFrame) && seek != 0 {
		return grab(ctx, source, 0)
	}
	return data, err
}

func inputArgs() []string {
	return []string{
		"-protocol_whitelist", "subfile,fd", "-f", "mov",
		"-enable_drefs", "0", "-use_absolute_path", "0",
		"-threads", "1", "-max_pixels", strconv.Itoa(maxPixels),
	}
}

func inputURL(size int64) string {
	// The child inherits one read-only regular descriptor as stdin. subfile
	// bounds its seekable byte window even if the opened inode later grows.
	// No supplied pathname or URL is ever given to either tool.
	return "subfile,,start,0,end," + strconv.FormatInt(size, 10) + ",,:fd:"
}

func probe(ctx context.Context, source recording.File) error {
	args := []string{"-v", "error", "-max_alloc", "67108864"}
	args = append(args, inputArgs()...)
	args = append(args, "-show_entries", "format=duration", "-of", "default=noprint_wrappers=1:nokey=1", inputURL(source.Size))
	data, exitedNonzero, err := runTool(ctx, probeTimeout, source.File, 128, "ffprobe", args)
	if err != nil {
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			return errors.Join(ErrInvalidVideo, err)
		}
		return err
	}
	duration, parseErr := strconv.ParseFloat(strings.TrimSpace(string(data)), 64)
	if exitedNonzero || parseErr != nil || !(duration > 0) || math.IsInf(duration, 0) {
		return ErrInvalidVideo
	}
	return nil
}

func grab(ctx context.Context, source recording.File, seek float64) ([]byte, error) {
	args := []string{"-hide_banner", "-nostdin", "-v", "error", "-max_alloc", "67108864", "-filter_threads", "1",
		"-ss", strconv.FormatFloat(seek, 'f', -1, 64)}
	args = append(args, inputArgs()...)
	args = append(args, "-i", inputURL(source.Size), "-an", "-sn", "-dn", "-frames:v", "1", "-vf", "scale='min(1280,iw)':-2",
		"-q:v", "3", "-c:v", "mjpeg", "-threads:v", "1", "-f", "image2pipe", "pipe:1")
	data, exitedNonzero, err := runTool(ctx, grabTimeout, source.File, MaxJPEGBytes, "ffmpeg", args)
	if err != nil {
		return nil, err
	}
	// Like Python, no bytes may mean a seek past EOF, even on nonzero exit.
	if len(data) == 0 {
		return nil, ErrNoFrame
	}
	conf, err := jpeg.DecodeConfig(bytes.NewReader(data))
	if exitedNonzero || err != nil || !bytes.HasSuffix(data, []byte{0xff, 0xd9}) ||
		conf.Width <= 0 || conf.Width > 1280 || conf.Height <= 0 || int64(conf.Width)*int64(conf.Height) > maxPixels {
		return nil, ErrOutput
	}
	return data, nil
}

// runTool returns a nonzero-exit flag separately from start/cancellation/I/O
// errors. Do not expose paths, command arguments, or tool diagnostics.
func runTool(ctx context.Context, timeout time.Duration, source *os.File, limit int, binary string, args []string) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	// Inherited descriptors share an offset with the parent and each child
	// runs serially. Always start at byte zero, including on the fallback.
	if _, err := source.Seek(0, 0); err != nil {
		return nil, false, ErrInput
	}
	deadline, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	runCtx, cancel := context.WithCancel(deadline)
	defer cancel()
	out := limitedOutput{limit: limit, cancel: cancel}
	p, err := procgroup.Start(runCtx, procgroup.Options{
		Env: []string{"LC_ALL=C"}, Stdin: source, Stdout: &out, WaitDelay: 200 * time.Millisecond,
	}, binary, args...)
	if err != nil {
		if deadline.Err() != nil {
			return nil, false, deadline.Err()
		}
		return nil, false, ErrTool
	}
	err = p.Wait()
	if deadline.Err() != nil {
		return nil, false, deadline.Err()
	}
	if out.overflow {
		return nil, false, ErrOutput
	}
	if err != nil {
		// procgroup joins exit errors with any supervision/I/O errors. Only
		// a plain exit by the tool is eligible for no-frame fallback.
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			errs := joined.Unwrap()
			if len(errs) == 1 {
				if exit, ok := errs[0].(*exec.ExitError); ok && exit.Exited() {
					return out.data.Bytes(), true, nil
				}
			}
		}
		return nil, false, ErrTool
	}
	return out.data.Bytes(), false, nil
}

type limitedOutput struct {
	data     bytes.Buffer
	limit    int
	cancel   context.CancelFunc
	overflow bool
}

func (o *limitedOutput) Write(p []byte) (int, error) {
	if len(p) > o.limit-o.data.Len() {
		o.overflow = true
		o.cancel()
		return 0, ErrOutput
	}
	return o.data.Write(p)
}
