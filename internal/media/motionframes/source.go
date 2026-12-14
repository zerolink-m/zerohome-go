// Package motionframes decodes live Hub video in an isolated media worker.
// The worker must provide OS resource limits and isolation; procgroup is not a sandbox.
package motionframes

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
	"github.com/zerolink-m/zerohome-go/internal/motion"
)

const (
	width           = 640
	height          = 360
	progressTimeout = 10 * time.Second
)

type source struct {
	parent  context.Context
	run     context.Context
	cancel  context.CancelFunc
	sub     *ingest.Subscription
	process *procgroup.Process
	latest  chan motion.Frame
	done    chan struct{}
}

// Open starts one attempt for a trusted camera mapping in motion.Config.OpenFrames.
// Generation zero is valid, never a wildcard. The caller must Close before retrying.
func Open(ctx context.Context, hub *ingest.Hub, generation uint64) (motion.FrameSource, error) {
	if hub == nil || ctx == nil {
		return nil, errors.New("missing motion worker input")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	gen := hub.Generation()
	if gen.ID != generation {
		return nil, motion.ErrSourceUnavailable
	}
	sub, ok := hub.SubscribeLiveGeneration(generation)
	if !ok {
		return nil, motion.ErrSourceUnavailable
	}
	run, cancel := context.WithCancel(ctx)
	s := &source{parent: ctx, run: run, cancel: cancel, sub: sub, latest: make(chan motion.Frame, 1), done: make(chan struct{})}
	if err := s.start(gen.Ended); err != nil {
		cancel()
		sub.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Join(motion.ErrSourceUnavailable, err)
	}
	return s, nil
}

func (s *source) start(ended <-chan struct{}) error {
	if err := s.sub.Err(); err != nil {
		return err
	}
	stdin, feed, err := os.Pipe()
	if err != nil {
		return err
	}
	defer stdin.Close()
	drain, stdout, err := os.Pipe()
	if err != nil {
		feed.Close()
		return err
	}
	defer stdout.Close()
	// Select rather than duplicate frames across timestamp gaps. Keep the
	// detector's coordinate space fixed without stretching the image.
	filter := fmt.Sprintf(`select=isnan(prev_selected_t)+gte(t-prev_selected_t\,1),scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2`, width, height, width, height)
	s.process, err = procgroup.Start(s.run, procgroup.Options{Stdin: stdin, Stdout: stdout, Env: []string{}, Dir: "/"},
		"/usr/bin/ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-filter_threads", "1",
		"-protocol_whitelist", "pipe", "-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0",
		"-probesize", "32768", "-analyzeduration", "100000", "-threads", "1", "-max_pixels", "8294400", "-i", "pipe:0",
		"-map", "0:v:0", "-an", "-sn", "-dn", "-vf", filter, "-fps_mode", "passthrough",
		"-threads", "1", "-pix_fmt", "bgr24", "-c:v", "rawvideo", "-f", "rawvideo", "-flush_packets", "1", "pipe:1")
	if err != nil {
		feed.Close()
		drain.Close()
		return err
	}
	go s.supervise(ended, feed, drain)
	return nil
}

func (s *source) supervise(ended <-chan struct{}, feed, drain *os.File) {
	defer close(s.done)
	pumps := make(chan struct{}, 2)
	go func() { s.writeSegments(feed); pumps <- struct{}{} }()
	go func() { s.readFrames(drain); pumps <- struct{}{} }()
	remaining := 2
	select {
	case <-ended:
	case <-s.run.Done():
	case <-s.process.Done():
	case <-pumps:
		remaining--
	}
	s.cancel()
	s.sub.Close()
	feed.Close()
	drain.Close()
	for range remaining {
		<-pumps
	}
	s.process.Wait()
}

func (s *source) writeSegments(feed *os.File) {
	for {
		segment, err := s.sub.Next(s.run)
		if err != nil || s.sub.Err() != nil || feed.SetWriteDeadline(time.Now().Add(progressTimeout)) != nil {
			return
		}
		if _, err := feed.Write(segment); err != nil {
			return
		}
	}
}

func (s *source) readFrames(drain *os.File) {
	for s.run.Err() == nil {
		if drain.SetReadDeadline(time.Now().Add(progressTimeout)) != nil {
			return
		}
		pixels := make([]byte, width*height*3)
		if _, err := io.ReadFull(drain, pixels); err != nil {
			return
		}
		// Receipt is an estimate, not the camera clock. Never re-stamp on Next
		// or queue a decoder burst behind a slow detector.
		frame := motion.Frame{Width: width, Height: height, Pixels: pixels, Estimated: true, CapturedAt: time.Now()}
		select {
		case <-s.latest:
		default:
		}
		s.latest <- frame // sole sender, one slot
	}
}

func (s *source) Next(ctx context.Context) (motion.Frame, error) {
	var frame motion.Frame
	select {
	case <-ctx.Done():
	case <-s.run.Done():
	case frame = <-s.latest:
	}
	// Cancellation and reset must win even if a decoded frame was ready.
	if err := ctx.Err(); err != nil {
		s.cancel()
		return motion.Frame{}, err
	}
	if err := s.parent.Err(); err != nil {
		return motion.Frame{}, err
	}
	select {
	case <-s.process.Done():
		return motion.Frame{}, motion.ErrSourceUnavailable
	default:
	}
	if s.run.Err() != nil || s.sub.Err() != nil || time.Since(frame.CapturedAt) >= progressTimeout {
		return motion.Frame{}, motion.ErrSourceUnavailable
	}
	return frame, nil
}

func (s *source) Close() {
	s.cancel()
	<-s.done
}
