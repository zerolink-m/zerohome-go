// Package recordingsnapshot extracts uncached JPEG previews of local MP4 recordings.
package recordingsnapshot

import (
	"context"
	"errors"
	"math"
)

const (
	DefaultSeekSeconds = 1.0
	MaxRecordingBytes  = 128 << 20
	MaxJPEGBytes       = 4 << 20
)

var (
	ErrInvalidSeek  = errors.New("invalid recording snapshot timestamp")
	ErrInputSize    = errors.New("recording exceeds snapshot input limit")
	ErrInput        = errors.New("could not read recording for snapshot")
	ErrInvalidVideo = errors.New("recording is damaged or is not a video")
	ErrNoFrame      = errors.New("could not obtain a frame from recording")
	ErrOutput       = errors.New("invalid or oversized recording snapshot output")
	ErrTool         = errors.New("could not run recording snapshot tool")
	ErrUnsupported  = errors.New("recording snapshots require Linux")
)

// Extract reads id from the exact trusted cameraRoot (not a general recordings
// parent). The caller must authorize the local camera and select its trusted
// absolute directory before calling Extract. File lookup errors come from
// package recording. FFmpeg and ffprobe are resolved through the service's
// trusted PATH and must support the seekable fd: protocol.
//
// at is an optional offset in seconds. A nil offset seeks to one second; a
// nonzero offset yielding no frame is retried once at zero. Nothing is cached.
func Extract(ctx context.Context, cameraRoot, id string, at *float64) ([]byte, error) {
	seek := DefaultSeekSeconds
	if at != nil {
		seek = *at
	}
	// FFmpeg represents timestamps in signed microseconds. Reject values that
	// cannot be represented before formatting the -ss argument.
	if math.IsNaN(seek) || seek < 0 || seek >= float64(math.MaxInt64)/1e6 {
		return nil, ErrInvalidSeek
	}
	return extract(ctx, cameraRoot, id, seek)
}
