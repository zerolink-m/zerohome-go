package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/protocol"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type cameraDeleteRepository interface {
	DeleteCamera(context.Context, store.Principal, int64) error
}

func (s *server) serveCameraDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/cams/")
	if !ok || rawID == "" || rawID == "bulk" || strings.ContainsRune(rawID, '/') {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	if trailingSlash {
		target := *r.URL
		target.Path, target.RawPath = path, strings.TrimSuffix(target.RawPath, "/")
		target.Scheme, target.Host = "http", r.Host
		if r.TLS != nil {
			target.Scheme = "https"
		}
		w.Header().Set("Location", target.String())
		w.Header().Set("Content-Length", "0")
		w.Header().Set("Cursed-Code", "055")
		w.WriteHeader(http.StatusTemporaryRedirect)
		return true
	}
	result, err := s.deleteCamera(r, repo, rawID)
	if errors.Is(err, store.ErrImportedCameraDeleteViaConnection) {
		// App-specific pinned code, not in the CursedAPI protocol's catalog.
		s.writeError(w, r, protocol.Code{Number: "400", Detail: "The imported camera can only be deleted with its connection.", HTTPStatus: http.StatusBadRequest},
			"Импортированную камеру можно удалить только вместе с соединением")
	} else {
		s.writeSessionItems(w, r, result, err)
	}
	return true
}

func (s *server) deleteCamera(r *http.Request, repo cameraDeleteRepository, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitCameraWrite(r, now); err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	path := object{}
	id := parseItemPathInt(path, "id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}
	// The DB-only route cannot fence an active or in-flight local viewer.
	if s.streamManager != nil || s.localHLS != nil || s.webRTCSource != nil {
		return result, s.sessionError("307", "Camera deletion is unavailable while live media is configured", nil)
	}
	// The pinned single DELETE has no request body dependency; unlike bulk,
	// query/body options do not participate in this operation.
	err = repo.DeleteCamera(ctx, p, id)
	switch {
	case errors.Is(err, store.ErrCameraNotFound):
		return result, s.sessionError("215", "Camera not found", nil)
	case errors.Is(err, store.ErrCameraNotManageable), errors.Is(err, store.ErrForbidden):
		return result, s.sessionError("189", "Удаление камеры доступно только владельцу или admin", nil)
	case errors.Is(err, store.ErrImportedCameraDeleteViaConnection):
		return result, err
	case errors.Is(err, store.ErrCameraDeleteLocked):
		return result, s.sessionError("307", "Camera has dependencies that require cleanup outside the database", nil)
	case err != nil:
		return result, s.sessionFailure("delete camera")
	}
	return cursedapi.Result{Code: "DELETED", Data: object{"cam": object{"id": id}}}, nil
}
