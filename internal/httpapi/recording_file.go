package httpapi

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/protocol"
	"github.com/zerolink-m/zerohome-go/internal/media/rangehttp"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type recordingFileRepository interface {
	recordingReadRepository
	ShareAccessRepository
	ReadSharedCameraRecordingDirectory(context.Context, int64) (store.CameraRecordingDirectory, error)
}

func (s *server) serveRecordingFile(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(recordingFileRepository)
	if !ok || s.recordingRoot == "" || r.Method != http.MethodGet {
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
	name, ok := strings.CutSuffix(rest, "/file")
	if !ok || name == "" || strings.ContainsRune(name, '/') {
		return false
	}

	// All byte and error responses are private so subsequent requests must
	// pass the live authorization checks, including share revocation.
	w.Header().Set("Cache-Control", "private, no-store")
	if err := s.writeRecordingFile(w, r, repo, cameraID, name); err != nil {
		s.writeRecordingError(w, r, err)
	}
	return true
}

func (s *server) writeRecordingFile(w http.ResponseWriter, r *http.Request, repo recordingFileRepository, rawID, name string) error {
	now := s.now()
	const capacity, refill = 20, 20.0 / 60
	remaining, retry := s.recordingFileLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)

	dir, err := s.authorizeRecordingDirectory(ctx, r, repo, rawID, name, now)
	if err != nil {
		cancel()
		return err
	}
	defer s.recordingReaders.begin(dir, name)()
	file, err := recording.OpenFile(ctx, s.recordingRoot, dir, name)
	cancel()
	switch {
	case errors.Is(err, recording.ErrNotFound), errors.Is(err, recording.ErrDirectory):
		return s.sessionError("215", "Recording not found", nil)
	case err != nil:
		return s.sessionFailure("open recording file")
	}
	defer file.Close()
	if err := rangehttp.Serve(w, r, requestReaderAt{r.Context(), file.File}, rangehttp.Representation{
		Size: file.Size, ContentType: "video/mp4", ETag: file.ETag,
		LastModified: file.Modified.UTC().Format(http.TimeFormat),
		Headers:      http.Header{"Content-Disposition": {mime.FormatMediaType("attachment", map[string]string{"filename": name})}},
	}); err != nil {
		// Transfer errors after headers cannot be turned into JSON responses.
		if rw, ok := w.(*responseWriter); ok && rw.status == 0 {
			s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionFailure("serve recording file"))
		}
	}
	return nil
}

// Stop fetching further chunks on cancellation, but never drop the reader
// registration until the current I/O returns and the file closes.
type requestReaderAt struct {
	ctx context.Context
	src io.ReaderAt
}

func (r requestReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.ReadAt(p, off)
}

func (s *server) writeRecordingError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, store.ErrRecordingNotConfigured) {
		s.writeError(w, r, protocol.Code{Number: "389", Detail: "Recording is not configured for this camera.", HTTPStatus: http.StatusConflict},
			"Запись не настроена для этой камеры")
	} else {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
	}
}

// authorizeRecordingDirectory is shared by the file and snapshot endpoints so
// both apply the same live session/share checks and exact directory assignment.
func (s *server) authorizeRecordingDirectory(ctx context.Context, r *http.Request, repo recordingFileRepository, rawID, name string, now time.Time) (string, error) {
	raw, query := recordingCredential(r)
	if raw == "" {
		return "", s.sessionError("177", "Токен отсутствует", cursedapi.Record{
			"headers": cursedapi.Record{"Authorization": cursedapi.Record{"error": "token is required", "required": true, "type": "string"}},
		})
	}
	p, err := s.authenticateRecordingSession(ctx, r.UserAgent(), raw, query, now)
	if err != nil {
		return "", err
	}
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "id", rawID)
	if len(paths) != 0 {
		return "", s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}

	var dir store.CameraRecordingDirectory
	if p.UserID > 0 {
		dir, err = repo.ReadCameraRecordingDirectory(ctx, p, id)
	} else {
		scope := store.ShareScope{Type: "record", DeviceType: "cams", DeviceID: id, Filename: name}
		if _, err := s.authConfig.AuthorizeShareAccess(ctx, repo, raw, query, scope, now); err != nil {
			switch {
			case errors.Is(err, ErrShareTokenInvalid):
				return "", s.sessionError("167", "Токен невалиден или отозван", nil)
			case errors.Is(err, ErrShareTokenExpired):
				return "", s.sessionError("170", "Токен истёк", nil)
			case errors.Is(err, ErrShareScopeMismatch):
				return "", s.sessionError("167", "Токен доступа не подходит для этого ресурса", nil)
			case errors.Is(err, store.ErrShareNotFound), errors.Is(err, store.ErrShareInvalidScope):
				return "", s.sessionError("167", "Ссылка доступа отозвана или невалидна", nil)
			default:
				return "", s.sessionFailure("check recording share")
			}
		}
		dir, err = repo.ReadSharedCameraRecordingDirectory(ctx, id)
	}
	switch {
	case errors.Is(err, store.ErrCameraNotFound):
		return "", s.sessionError("215", "Camera not found", nil)
	case errors.Is(err, store.ErrRecordingCloudCamera):
		return "", s.sessionError("269", "Локальная запись недоступна для облачной камеры", nil)
	case errors.Is(err, store.ErrRecordingNotConfigured):
		return "", err
	case err != nil:
		return "", s.sessionFailure("read recording directory")
	}
	if !store.MatchesCameraRecordingDirectory(s.recordingRoot, id, dir.Path) {
		return "", s.sessionError("215", "Recording not found", nil)
	}
	return dir.Path, nil
}

func recordingCredential(r *http.Request) (string, bool) {
	if token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		if token = strings.TrimSpace(token); token != "" {
			return token, false
		}
	}
	values := r.URL.Query()["token"]
	if len(values) == 0 {
		return "", true
	}
	return values[len(values)-1], true
}

// A zero principal with no error means the credential must pass the share
// resolver. An expired session or a UA mismatch must not fall through.
func (s *server) authenticateRecordingSession(ctx context.Context, ua, raw string, query bool, now time.Time) (store.Principal, error) {
	candidates := []string{raw}
	// A 43-byte opaque token can have at most four separators.
	if query && len(raw) > 43 && len(raw) <= 47 {
		if undashed := undashShareQueryToken(raw); undashed != raw {
			candidates = append(candidates, undashed)
		}
	}
	for _, token := range candidates {
		if len(token) != 43 || strings.Trim(token, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") != "" {
			continue
		}
		p, err := s.sessions.AuthenticateRequest(ctx, token, ua, now)
		switch {
		case err == nil && p.UserID > 0:
			return p, nil
		case errors.Is(err, store.ErrTokenInvalid):
			continue
		case err == nil:
			return store.Principal{}, s.sessionError("167", "Токен невалиден или отозван", nil)
		case errors.Is(err, store.ErrUserAgentMismatch):
			return store.Principal{}, s.sessionError("167", "User-Agent не совпадает с сессией — сессия удалена", nil)
		case errors.Is(err, store.ErrTokenExpired):
			return store.Principal{}, s.sessionError("170", "Сессия истекла", nil)
		default:
			return store.Principal{}, s.sessionFailure("authenticate recording request")
		}
	}
	return store.Principal{}, nil
}
