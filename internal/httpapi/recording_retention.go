package httpapi

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type retentionPreviewRepository interface {
	PreviewRecordingRetention(context.Context, store.Principal, int64, time.Time, time.Duration, store.RecordingActivitySource) ([]recording.Metadata, error)
}

type retentionPreviewHandler struct {
	repo   retentionPreviewRepository
	maxAge time.Duration
	source store.RecordingActivitySource
}

// Go-only: the client supplies neither policy nor activity assertions.
func (s *server) serveRetentionPreview(w http.ResponseWriter, r *http.Request) bool {
	item, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	raw, action, _ := strings.Cut(item, "/")
	if !ok || raw == "" || action != "recording-retention/preview" || r.Method != http.MethodGet || r.URL.EscapedPath() != r.URL.Path {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.previewRetention(r, raw)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) previewRetention(r *http.Request, raw string) (cursedapi.Result, error) {
	var empty cursedapi.Result
	now := s.now()
	if err := s.limitCameraRead(r, now); err != nil {
		return empty, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return empty, err
	}
	if p.UserID <= 0 || p.Role != "admin" {
		return empty, s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw || r.URL.RawQuery != "" {
		return empty, s.sessionError("269", "Request validation failed", nil)
	}
	h := s.retentionPreview
	rows, err := h.repo.PreviewRecordingRetention(ctx, p, id, now, h.maxAge, h.source)
	// Never forward arbitrary source errors or return partial results.
	if err != nil || ctx.Err() != nil || rows == nil {
		return empty, s.sessionError("332", "Recording retention preview unavailable", nil)
	}
	var total int64
	for _, row := range rows {
		if row.SizeBytes < 0 || row.SizeBytes > math.MaxInt64-total {
			return empty, s.sessionError("332", "Recording retention preview unavailable", nil)
		}
		total += row.SizeBytes
	}
	return cursedapi.Result{Code: "SUCCESS", Data: object{
		"dry_run": true, "camera_id": id, "before": now.UTC().Add(-h.maxAge),
		"candidate_bytes": total, "candidates": rows,
	}}, nil
}
