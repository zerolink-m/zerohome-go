package stagingpipe

import (
	"context"
	"errors"
	"io"
	"os"
	"time"
)

var (
	ErrOptions       = errors.New("staging pipe: invalid live pipe options")
	ErrReadyTimeout  = errors.New("staging pipe: media readiness deadline expired")
	ErrFragmentStall = errors.New("staging pipe: fMP4 progress deadline expired")
	ErrHLSStall      = errors.New("staging pipe: HLS progress deadline expired")
)

// ReadPipe and WritePipe require working deadlines. Use ends of a pollable
// anonymous pipe. Descriptor adoption, direction and provenance checks, and
// closing the bridge are all the caller's responsibility.
type ReadPipe interface {
	io.Reader
	SetReadDeadline(time.Time) error
}

type WritePipe interface {
	io.Writer
	SetWriteDeadline(time.Time) error
}

// ReceiveOptions bounds startup and independent post-readiness progress.
// Zero selects 20s for startup and 10s for either progress deadline.
type ReceiveOptions struct {
	ReadyTimeout    time.Duration
	FragmentTimeout time.Duration
	HLSTimeout      time.Duration
}

// Receive reads validated records in wire order and calls accept synchronously.
// Accept must be a bounded, local operation (never wait on a viewer). There is
// no record queue or read goroutine. Readiness is reached after delivering the
// first fragment and HLS snapshot; Init must already have been delivered.
// Every return is terminal, including EOF: the caller must invalidate all
// published media and close the bridge, not continue with a new Reader.
func Receive(ctx context.Context, pipe ReadPipe, opts ReceiveOptions, accept func(Record) error) error {
	if pipe == nil || accept == nil || opts.ReadyTimeout < 0 || opts.FragmentTimeout < 0 || opts.HLSTimeout < 0 {
		return ErrOptions
	}
	if opts.ReadyTimeout == 0 {
		opts.ReadyTimeout = 20 * time.Second
	}
	if opts.FragmentTimeout == 0 {
		opts.FragmentTimeout = 10 * time.Second
	}
	if opts.HLSTimeout == 0 {
		opts.HLSTimeout = 10 * time.Second
	}
	startup := time.Now().Add(opts.ReadyTimeout)
	var fragment, hls time.Time
	r := NewReader(pipe)
	for {
		deadline, timeout := startup, ErrReadyTimeout
		ready := !fragment.IsZero() && !hls.IsZero()
		if ready {
			deadline, timeout = fragment, ErrFragmentStall
			if hls.Before(deadline) {
				deadline, timeout = hls, ErrHLSStall
			}
		}
		var rec Record
		err := withDeadline(ctx, pipe.SetReadDeadline, deadline, timeout, func() error {
			var err error
			rec, err = r.Next()
			return err
		})
		if err != nil {
			return err
		}
		if err := accept(rec); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		now := time.Now()
		if !now.Before(deadline) {
			return timeout
		}
		switch rec.Kind {
		case Fragment:
			fragment = now.Add(opts.FragmentTimeout)
		case HLS:
			hls = now.Add(opts.HLSTimeout)
		}
		if !ready && !fragment.IsZero() && !hls.IsZero() {
			fragment, hls = now.Add(opts.FragmentTimeout), now.Add(opts.HLSTimeout)
		}
	}
}

// NewPipeWriter creates a writer for an exclusively owned, deadline-capable
// pipe end. Each Write is bounded by timeout and the lifetime context. A
// failure is terminal; the caller must close the pipe and stop its producer.
// A broken pipe is returned as the underlying I/O error (e.g. EPIPE on Linux).
func NewPipeWriter(ctx context.Context, pipe WritePipe, timeout time.Duration) (*PipeWriter, error) {
	if pipe == nil || timeout <= 0 {
		return nil, ErrOptions
	}
	return &PipeWriter{ctx: ctx, pipe: pipe, timeout: timeout, writer: NewWriter(pipe)}, nil
}

// PipeWriter serially writes validated records without a background queue.
type PipeWriter struct {
	ctx     context.Context
	pipe    WritePipe
	timeout time.Duration
	writer  *Writer
	err     error
}

func (w *PipeWriter) Write(r Record) error {
	if w.err == nil {
		w.err = withDeadline(w.ctx, w.pipe.SetWriteDeadline, time.Now().Add(w.timeout), os.ErrDeadlineExceeded, func() error {
			return w.writer.Write(r)
		})
	}
	return w.err
}

func withDeadline(ctx context.Context, set func(time.Time) error, deadline time.Time, timeout error, run func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	limit := deadline
	if ctxDeadline, ok := ctx.Deadline(); ok && !ctxDeadline.After(limit) {
		limit, timeout = ctxDeadline, context.DeadlineExceeded
	}
	if !time.Now().Before(limit) {
		return timeout
	}
	if err := set(limit); err != nil {
		return err
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		_ = set(time.Now()) // the initial deadline still bounds the operation
	})
	err := run()
	if !stop() {
		<-interrupted
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, os.ErrDeadlineExceeded) || (err == nil && !time.Now().Before(limit)) {
		return timeout
	}
	return err
}
