package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type cameraDeleteRepository interface {
	DeleteCamera(context.Context, store.Principal, int64) error
}

type cameraBulkDeleteRepository interface {
	DeleteCameras(context.Context, store.Principal, []int64, bool) (map[int64]error, error)
}

const importedDeleteMessage = "Импортированную камеру можно удалить только вместе с соединением"

func (s *server) serveCameraDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/cams/")
	rawID, bulk := strings.CutPrefix(rawID, "bulk/")
	if !ok || rawID == "" || !bulk && rawID == "bulk" || strings.ContainsRune(rawID, '/') {
		return false
	}
	if _, ok := repo.(cameraBulkDeleteRepository); bulk && !ok {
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
	result, err := s.deleteCamera(r, repo, rawID, bulk)
	if errors.Is(err, store.ErrImportedCameraDeleteViaConnection) {
		// App-specific pinned code, not in the CursedAPI protocol's catalog.
		if result.Data == nil {
			result.Data = object{}
		}
		body, marshalErr := json.Marshal(object{
			"code": "400", "code_detail": "The imported camera can only be deleted with its connection.",
			"metadata": metadata(r, s.now()), "error": object{"error": importedDeleteMessage}, "data": result.Data,
		})
		if marshalErr != nil {
			s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
			return true
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(body)
	} else {
		s.writeSessionItems(w, r, result, err)
	}
	return true
}

func (s *server) deleteCamera(r *http.Request, repo cameraDeleteRepository, rawID string, bulk bool) (cursedapi.Result, error) {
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
	var id int64
	var ids []int64
	var partial bool
	if bulk {
		partial, err = s.sessionDeleteOptions(r)
		if err != nil {
			return result, err
		}
		ids, err = s.parseBulkSessionIDs(rawID)
		if err != nil {
			return result, err
		}
	} else {
		path := object{}
		id = parseItemPathInt(path, "id", rawID)
		if len(path) != 0 {
			return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
		}
	}
	// The DB-only route cannot fence an active or in-flight local viewer.
	if s.streamManager != nil || s.localHLS != nil || s.webRTCSource != nil {
		return result, s.sessionError("307", "Camera deletion is unavailable while live media is configured", nil)
	}
	if bulk {
		return s.deleteCameras(ctx, repo.(cameraBulkDeleteRepository), p, ids, partial)
	}
	// Single DELETE ignores query and body options.
	if err := repo.DeleteCamera(ctx, p, id); err != nil {
		return result, s.cameraDeleteFailure(err)
	}
	return cursedapi.Result{Code: "DELETED", Data: object{"cam": object{"id": id}}}, nil
}

func cameraDeleteCause(err error) (string, string) {
	switch {
	case errors.Is(err, store.ErrCameraNotFound):
		return "215", "Camera not found"
	case errors.Is(err, store.ErrCameraNotManageable):
		return "189", "Удаление камеры доступно только владельцу или admin"
	case errors.Is(err, store.ErrImportedCameraDeleteViaConnection):
		return "400", importedDeleteMessage
	case errors.Is(err, store.ErrCameraDeleteLocked):
		return "307", "Camera has dependencies that require cleanup outside the database"
	default:
		return "", ""
	}
}

func (s *server) cameraDeleteFailure(err error) error {
	if errors.Is(err, store.ErrForbidden) {
		err = store.ErrCameraNotManageable
	}
	code, msg := cameraDeleteCause(err)
	switch code {
	case "400":
		return err
	case "":
		return s.sessionFailure("delete camera")
	default:
		return s.sessionError(code, msg, nil)
	}
}

func (s *server) deleteCameras(ctx context.Context, repo cameraBulkDeleteRepository, p store.Principal, ids []int64, partial bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	outcomes, err := repo.DeleteCameras(ctx, p, ids, partial)
	if err != nil {
		return result, s.cameraDeleteFailure(err)
	}
	succeeded := make([]object, 0, len(ids))
	var failed []object
	var first error
	for _, id := range ids {
		err, ok := outcomes[id]
		if !ok || len(outcomes) != len(ids) {
			return result, s.sessionFailure("delete cameras: invalid result IDs")
		}
		if err == nil {
			succeeded = append(succeeded, object{"id": id})
			continue
		}
		code, message := cameraDeleteCause(err)
		if !partial || code == "" {
			return result, s.cameraDeleteFailure(err)
		}
		if first == nil {
			first = err
		}
		failed = append(failed, object{"id": id, "error": object{"error": message}})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "DELETED", Data: object{"cams": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_DELETED", Data: object{"cams": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.cameraDeleteFailure(first)
	}
	return result, nil
}
