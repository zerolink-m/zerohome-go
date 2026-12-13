//go:build !linux

// Package procgroup provides safe, owned process-group cleanup on Linux.
package procgroup

import (
	"context"
	"io"
	"time"
)

type Options struct {
	Dir            string
	Env            []string
	Stdin          io.Reader
	Stdout, Stderr io.Writer
	TermGrace      time.Duration
	WaitDelay      time.Duration
}

type Process struct{}

func Start(ctx context.Context, _ Options, _ string, _ ...string) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, ErrUnsupported
}

func (*Process) Done() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (*Process) Wait() error { return ErrUnsupported }
