//go:build !linux

package recorder

import (
	"context"
	"time"
)

func checkDestination(string, int64) error { return ErrUnsupported }

func record(context.Context, string, int64, []byte, string, time.Duration) (string, error) {
	return "", ErrUnsupported
}
