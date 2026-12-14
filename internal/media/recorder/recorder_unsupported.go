//go:build !linux

package recorder

import (
	"context"
	"time"
)

func checkDestination(string, int64) error { return ErrUnsupported }

func recordGuarded(context.Context, string, int64, []byte, string, time.Duration, func(context.Context, func() error) error) (string, error) {
	return "", ErrUnsupported
}
