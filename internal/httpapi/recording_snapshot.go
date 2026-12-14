package httpapi

import (
	"context"
	"errors"
	"math"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/media/recordingsnapshot"
)

const (
	recordingSnapshotPoints       = 3000
	recordingSnapshotPointsRefill = recordingSnapshotPoints / 60.0
	recordingSnapshotCost         = 3
)

func (s *server) serveRecordingSnapshot(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(recordingFileRepository)
	if !ok || s.recordingRoot == "" || runtime.GOOS != "linux" || r.Method != http.MethodGet {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	if !ok {
		return false
	}
	cameraID, rest, ok := strings.Cut(path, "/recordings/")
	if !ok || cameraID == "" || strings.ContainsRune(cameraID, '/') {
		return false
	}
	name, ok := strings.CutSuffix(rest, "/snapshot")
	if !ok || name == "" || strings.ContainsRune(name, '/') {
		return false
	}

	// Require live auth on every request even when the previous image was
	// successful. Do not write a persistent cache or publish cache validators.
	w.Header().Set("Cache-Control", "private, no-store")
	if err := s.writeRecordingSnapshot(w, r, repo, cameraID, name); err != nil && r.Context().Err() == nil {
		s.writeRecordingError(w, r, err)
	}
	return true
}

func (s *server) writeRecordingSnapshot(w http.ResponseWriter, r *http.Request, repo recordingFileRepository, cameraID, name string) error {
	now := s.now()
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	dir, err := s.authorizeRecordingDirectory(ctx, r, repo, cameraID, name, now)
	cancel()
	if err != nil {
		return err
	}
	var at *float64
	raw := ""
	if values := r.URL.Query()["at"]; len(values) != 0 {
		raw = values[len(values)-1]
		value := strings.TrimSpace(raw)
		n, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || strings.ContainsAny(value, "xX") {
			return s.recordingSnapshotSeekError(raw, false)
		}
		if n < 0 {
			return s.recordingSnapshotSeekError(raw, true)
		}
		at = &n
	}

	// There are no cache hits: each extraction consumes three points. Scale
	// the unit-cost limiter and translate its balance back to protocol points.
	now = s.now()
	remaining, retry := s.recordingSnapshotLimit.take(s.clientIP(r), now,
		recordingSnapshotPoints/recordingSnapshotCost, recordingSnapshotPointsRefill/recordingSnapshotCost)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining*recordingSnapshotCost, retry,
			recordingSnapshotPoints, recordingSnapshotPointsRefill)
		return s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	// Limit subprocesses and the number of JPEG buffers pinned by slow clients
	// independently of per-IP traffic limits. Never queue extraction requests.
	select {
	case s.recordingSnapshotSlots <- struct{}{}:
	default:
		return s.sessionError("373", "Recording snapshot service is busy", nil)
	}
	defer func() { <-s.recordingSnapshotSlots }()

	defer s.recordingReaders.begin(dir, name)()
	data, err := recordingsnapshot.Extract(r.Context(), dir, name, at)
	switch {
	case err == nil:
		// Hold the slot while sending the bounded JPEG; release it even if the
		// client stops reading. The pinned endpoint does not serve byte ranges.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(5 * time.Second))
		w.Header().Set("Content-Type", "image/jpeg")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return nil
	case errors.Is(err, recording.ErrNotFound), errors.Is(err, recording.ErrDirectory):
		return s.sessionError("215", "Recording not found", nil)
	case errors.Is(err, recordingsnapshot.ErrInvalidSeek):
		return s.recordingSnapshotSeekError(raw, true)
	case errors.Is(err, recordingsnapshot.ErrInvalidVideo):
		return s.sessionError("332", "Файл записи повреждён или не является видео", nil)
	case errors.Is(err, recordingsnapshot.ErrNoFrame):
		return s.sessionError("332", "Не удалось получить кадр из записи", nil)
	case errors.Is(err, context.DeadlineExceeded):
		return s.sessionError("332", "Таймаут получения кадра из записи", nil)
	default:
		// Do not return diagnostic strings from the filesystem or subprocess.
		return s.sessionError("332", "Internal server error", nil)
	}
}

func (s *server) recordingSnapshotSeekError(raw string, outOfRange bool) error {
	value := []rune(raw)
	if len(value) > 200 {
		raw = string(value[:200]) + "..."
	}
	field := cursedapi.Record{
		"error": "Input should be a valid number, unable to parse string as a number", "type": "float", "actual_type": "string", "value": raw,
	}
	if outOfRange {
		field = cursedapi.Record{"error": "out of range", "value": raw}
		if strings.HasPrefix(strings.TrimSpace(raw), "-") {
			field["min"] = 0
		}
	}
	return s.sessionError("066", "Invalid query parameters", itemField("query", "at", field))
}
