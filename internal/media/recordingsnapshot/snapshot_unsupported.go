//go:build !linux

package recordingsnapshot

import "context"

func extract(context.Context, string, string, float64) ([]byte, error) {
	return nil, ErrUnsupported
}
