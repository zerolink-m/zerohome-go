package httpapi

import (
	"context"
	"encoding/binary"
	"log/slog"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

const deviceActivityTimeout = 2 * time.Second

type cameraWatchRecorder interface {
	RecordCameraWatched(context.Context, int64, *store.Principal, time.Time) error
}

type cameraUseRecorder interface {
	RecordCameraUsed(context.Context, int64, *store.Principal, time.Time) error
}

type switchUseRecorder interface {
	RecordSwitchUsed(context.Context, int64, *store.Principal, time.Time) error
}

// Only call after a successful operation. A zero principal here must come
// from verified share authorization, never from failed authentication.
func recordDeviceActivity(parent context.Context, operation string, record func(context.Context, int64, *store.Principal, time.Time) error, id int64, principal store.Principal, at time.Time) bool {
	var actor *store.Principal
	if principal.UserID > 0 {
		actor = &principal
	}
	// The action already succeeded even if its client has disconnected.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), deviceActivityTimeout)
	defer cancel()
	if err := record(ctx, id, actor, at); err != nil {
		// Provider/SQL errors may carry sensitive data; don't log them.
		slog.Warn("device activity write failed", "operation", operation)
		return false
	}
	return true
}

// Ingest can also emit init and standalone boxes. Count a media fragment only
// when the chunk is a complete moof followed by an mdat with a payload.
func isCameraMediaFragment(chunk []byte) bool {
	moof, _ := cameraBoxSize(chunk, "moof")
	if moof == 0 {
		return false
	}
	mdat, header := cameraBoxSize(chunk[moof:], "mdat")
	return mdat > header && moof+mdat == len(chunk)
}

func cameraBoxSize(data []byte, kind string) (int, int) {
	if len(data) < 8 || string(data[4:8]) != kind {
		return 0, 0
	}
	size, header := uint64(binary.BigEndian.Uint32(data)), 8
	if size == 1 {
		header = 16
		if len(data) < header {
			return 0, 0
		}
		size = binary.BigEndian.Uint64(data[8:16])
	}
	if size < uint64(header) || size > uint64(len(data)) {
		return 0, 0
	}
	return int(size), header
}
