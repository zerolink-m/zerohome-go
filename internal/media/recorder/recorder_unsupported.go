//go:build !linux

package recorder

import (
	"context"
	"time"
)

func record(context.Context, string, int64, []byte, string, time.Duration) (string, error) {
	return "", ErrUnsupported
}
