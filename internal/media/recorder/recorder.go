// Package recorder remuxes finite fMP4 clips from bytes or one ingest generation.
// It does not open a media source or manage a camera/ingest lifecycle.
package recorder

import (
	"context"
	"errors"
	"time"
)

const (
	MaxInputBytes  = 64 << 20
	maxOutputBytes = 2 * MaxInputBytes
	runTimeout     = 30 * time.Second
)

var (
	ErrInput       = errors.New("recorder: invalid or oversized fMP4 input")
	ErrDestination = errors.New("recorder: scratch destination unavailable")
	ErrProcess     = errors.New("recorder: FFmpeg failed")
	ErrOutput      = errors.New("recorder: incomplete MP4 output")
	ErrUnsupported = errors.New("recorder: unsupported platform")
)

// Record remuxes caller-owned bytes from one fMP4 generation, starting at a
// video keyframe, to a conventional MP4 with video and optional audio. Input
// must be FFmpeg-style ftyp+moov, followed by complete moof+mdat pairs and an
// optional final mfra, and be no larger than MaxInputBytes. The caller must
// not mutate source until Record returns. Framing checks and FFmpeg protocol
// restrictions are not a sandbox for hostile media. A successful call
// returns a generated recording basename, not a path.
//
// scratchRoot must be a trusted, absolute scratch directory with a precreated
// child named by the positive decimal cameraID. Keep this tree private and
// stable during the call; never pass camera metadata or a request path here.
// No intermediate file is visible, and publication never replaces a name.
// Publication is atomic but not guaranteed durable across power loss.
//
// On Linux this requires procfs, pidfd group signaling, and a filesystem
// supporting O_TMPFILE. FFmpeg is resolved on the operator's trusted PATH and
// must support the seekable fd protocol. The job has a 30-second process
// deadline (or an earlier caller deadline), plus process shutdown time.
func Record(ctx context.Context, scratchRoot string, cameraID int64, source []byte) (string, error) {
	return record(ctx, scratchRoot, cameraID, source, "ffmpeg", runTimeout)
}

func record(ctx context.Context, root string, cameraID int64, source []byte, ffmpeg string, timeout time.Duration) (string, error) {
	return recordGuarded(ctx, root, cameraID, source, ffmpeg, timeout, nil)
}
