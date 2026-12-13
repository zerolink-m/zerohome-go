// Package vp8encoder is for an isolated media worker only. The caller must
// provide OS isolation and resource limits; a process group is not a sandbox.
package vp8encoder

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/ivf"
	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
)

const progressTimeout = 15 * time.Second

// Run consumes one generation's init and fragments. Write must be bounded and
// nonblocking (e.g. WebRTCEncoderInput.WriteVP8). Every return is terminal.
func Run(ctx context.Context, sub *ingest.Subscription, write func([]byte, time.Duration) error) error {
	if sub == nil || write == nil {
		return errors.New("vp8: missing input or output")
	}
	if err := sub.Err(); err != nil {
		return err
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	stdin, feed, err := os.Pipe()
	if err != nil {
		return err
	}
	drain, stdout, err := os.Pipe()
	if err != nil {
		stdin.Close()
		feed.Close()
		return err
	}
	// Only the two anonymous pipes; no caller-provided command, environment,
	// demuxer, external data references, source address or output path.
	p, err := procgroup.Start(run, procgroup.Options{Stdin: stdin, Stdout: stdout, Env: []string{}, Dir: "/"}, "/usr/bin/ffmpeg",
		"-nostdin", "-hide_banner", "-loglevel", "error", "-filter_threads", "1",
		"-protocol_whitelist", "pipe", "-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0",
		"-probesize", "32768", "-analyzeduration", "100000", "-threads", "1", "-max_pixels", "8294400", "-i", "pipe:0",
		"-map", "0:v:0", "-an", "-sn", "-dn", "-vf", "fps=20,scale=w=min(1280\\,iw):h=min(720\\,ih):force_original_aspect_ratio=decrease:force_divisible_by=2",
		"-pix_fmt", "yuv420p", "-c:v", "libvpx", "-threads", "1", "-deadline", "realtime", "-cpu-used", "8", "-lag-in-frames", "0", "-g", "20", "-b:v", "1M",
		"-flush_packets", "1", "-f", "ivf", "pipe:1")
	stdin.Close()
	stdout.Close()
	if err != nil {
		drain.Close()
		feed.Close()
		return err
	}
	// Join both pumps and reap even on malformed output or a blocked write.
	results := make(chan error, 2)
	go func() { results <- pump(run, sub, feed) }()
	go func() { results <- frames(run, drain, sub, write) }()
	remaining := 2
	select {
	case err = <-results:
		remaining--
	case <-p.Done():
		err = io.ErrUnexpectedEOF
	case <-ctx.Done():
		err = ctx.Err()
	}
	cancel()
	feed.Close()
	drain.Close()
	for range remaining {
		<-results
	}
	waitErr := p.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if reason := sub.Err(); reason != nil {
		return reason
	}
	// A forced shutdown normally reports cancellation and a kill signal.
	if errors.Is(waitErr, context.Canceled) {
		return err
	}
	return errors.Join(err, waitErr)
}

func pump(ctx context.Context, sub *ingest.Subscription, dst *os.File) error {
	for {
		segment, err := sub.Next(ctx)
		if err != nil {
			return err
		}
		if err := dst.SetWriteDeadline(time.Now().Add(progressTimeout)); err != nil {
			return err
		}
		if _, err := dst.Write(segment); err != nil {
			return err
		}
	}
}

func frames(ctx context.Context, src *os.File, sub *ingest.Subscription, write func([]byte, time.Duration) error) error {
	if err := src.SetReadDeadline(time.Now().Add(progressTimeout)); err != nil {
		return err
	}
	r, err := ivf.NewReader(src)
	if err != nil {
		return err
	}
	// The fixed-rate filter emits one IVF unit per sample. Pace fragment
	// bursts before fanout so they don't swamp the small per-viewer queues.
	const duration = time.Second / 20
	ticks, err := r.Header().Ticks90k(1)
	if err != nil || ticks != 4500 {
		return errors.New("vp8: unexpected frame rate")
	}
	var next time.Time
	var previous uint64
	for {
		if err := src.SetReadDeadline(time.Now().Add(progressTimeout)); err != nil {
			return err
		}
		f, err := r.ReadFrame()
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
		if !next.IsZero() {
			if f.Timestamp <= previous || f.Timestamp-previous != 1 {
				return errors.New("vp8: discontinuous timestamp")
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(next)):
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := sub.Err(); err != nil {
			return err
		}
		previous = f.Timestamp
		if now := time.Now(); now.Sub(next) > duration {
			next = now
		}
		next = next.Add(duration)
		if err := write(f.Data, duration); err != nil {
			return err
		}
	}
}
