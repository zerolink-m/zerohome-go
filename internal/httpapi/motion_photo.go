package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
	"github.com/zerolink-m/zerohome-go/internal/media/rangehttp"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type motionPhotoRepository interface {
	ReadMotionPhotoReference(context.Context, store.Principal, int64) (store.MotionPhotoReference, error)
}

func (s *server) serveMotionPhoto(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(motionPhotoRepository)
	if !ok || (s.motionPhotoStore == nil && s.motionPhotoLegacyStore == nil) || r.Method != http.MethodGet {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/motion_events/")
	if !ok {
		return false
	}
	rawID, ok := strings.CutSuffix(path, "/photo")
	if !ok || rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}

	w.Header().Set("Cache-Control", "private, no-store")
	photo, filename, err := s.readMotionPhoto(r, repo, rawID)
	if err != nil {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
		return true
	}
	const contentType = "image/jpeg"
	// filename has already been checked against the strict basename grammar.
	disposition := `attachment; filename="` + filename + `"`
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if !photo.Modified.IsZero() {
		// The pinned API permits byte ranges only on the legacy FileResponse
		// branch. Serve a bounded byte snapshot so ranges and validators refer
		// to exactly the bytes that passed validation.
		_ = rangehttp.Serve(w, r, bytes.NewReader(photo.Data), rangehttp.Representation{
			Size: int64(len(photo.Data)), ContentType: contentType,
			ETag:         fmt.Sprintf(`"%x"`, sha256.Sum256(photo.Data)),
			LastModified: photo.Modified.UTC().Format(http.TimeFormat),
			Headers:      http.Header{"Content-Disposition": {disposition}},
		})
		return true
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", disposition)
	w.Header().Set("Content-Length", strconv.Itoa(len(photo.Data)))
	_, _ = w.Write(photo.Data)
	return true
}

func (s *server) readMotionPhoto(r *http.Request, repo motionPhotoRepository, rawID string) (photo motionstore.LegacyPhoto, filename string, err error) {
	now := s.now()
	const capacity, refill = 100, 1
	remaining, retry := s.motionPhotoLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return photo, "", s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return photo, "", err
	}
	if p.UserID <= 0 {
		return photo, "", s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "event_id", rawID)
	if len(paths) != 0 {
		return photo, "", s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}
	ref, err := repo.ReadMotionPhotoReference(ctx, p, id)
	switch {
	case errors.Is(err, store.ErrMotionEventNotFound), errors.Is(err, store.ErrCameraNotFound), errors.Is(err, store.ErrForbidden):
		return photo, "", s.motionReadError(err)
	case err != nil:
		return photo, "", s.sessionFailure("authorize motion photo")
	}

	filename = ref.Filename
	if _, err := motionstore.Key(ref.CameraID, filename); err != nil {
		filename = "photo.jpg"
	}
	if ref.Key != "" {
		// A malformed, missing, or unavailable object must not fall through to
		// the legacy filename, and its key is never used in response headers.
		if reader, ok := s.motionPhotoStore.(interface {
			GetScopedContext(context.Context, int64, string) ([]byte, error)
		}); ok {
			photo.Data, err = reader.GetScopedContext(ctx, ref.CameraID, ref.Key)
		} else if s.motionPhotoStore != nil {
			photo.Data, err = s.motionPhotoStore.GetScoped(ref.CameraID, ref.Key)
		}
	} else if s.motionPhotoLegacyStore != nil {
		photo, err = s.motionPhotoLegacyStore.GetLegacy(ref.CameraID, ref.Filename)
	}
	if err != nil && !errors.Is(err, motionstore.ErrInvalidKey) && !errors.Is(err, motionstore.ErrTooLarge) {
		return motionstore.LegacyPhoto{}, "", s.sessionFailure("read motion photo")
	}
	// Check the JPEG start-of-image marker without decoding untrusted pixels.
	// The pinned API returns original bytes, including marker-only fixtures.
	if err != nil || !bytes.HasPrefix(photo.Data, []byte{0xff, 0xd8}) {
		return motionstore.LegacyPhoto{}, "", s.sessionError("215", "Фото не найдено", nil)
	}
	return photo, filename, nil
}
