package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type cameraMotionControlRepository interface {
	ReadCameraMotionStatus(context.Context, store.Principal, int64, string, string) (store.CameraMotionStatus, error)
	SetCameraMotionPaused(context.Context, store.Principal, int64, string, string, bool) error
}

// Provisional Go contract (original Python unavailable; no parity claim):
// ZEROHOME_ENABLE_CAMERA_MOTION_CONTROL=1 enables GET /v1/cams/{id}/motion/status
// and POST .../start (paused=false) or .../stop (paused=true). No body required.
// All three return HTTP 200, code 000, data {"cam":{"id":42,"motion_paused":true}}
// for a paused camera. GET also includes motion_active (null if unknown).
func (s *server) serveCameraMotionControl(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraMotionControlRepository)
	if !ok || r.URL.EscapedPath() != r.URL.Path {
		return false
	}
	item, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	raw, action, _ := strings.Cut(item, "/")
	if !ok || raw == "" {
		return false
	}
	var limit func(*http.Request, time.Time) error
	switch {
	case r.Method == http.MethodGet && action == "motion/status":
		limit = s.limitCameraRead
	case r.Method == http.MethodPost && (action == "motion/start" || action == "motion/stop"):
		limit = s.limitCameraWrite
	default:
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	now := s.now()
	var result cursedapi.Result
	err := limit(r, now)
	if err == nil {
		result, err = s.cameraMotionControl(r, repo, raw, action, now)
	}
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) cameraMotionControl(r *http.Request, repo cameraMotionControlRepository, raw, action string, now time.Time) (result cursedapi.Result, err error) {
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	if len(r.Header.Values("Authorization")) > 1 || len(r.Header.Values("User-Agent")) > 1 {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	token, err := s.extractBearer(r)
	if err != nil {
		return result, err
	}
	p, err := s.authenticateBearer(ctx, r, token, now)
	if err != nil {
		return result, err
	}
	if p.UserID <= 0 || p.SessionID <= 0 || p.Role != "user" && p.Role != "admin" {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
		return result, s.sessionError("269", "Request validation failed", itemField("path", "cam_id", object{"error": "expected a positive decimal integer", "type": "int"}))
	}
	cam := object{"id": id}
	if action == "motion/status" {
		var status store.CameraMotionStatus
		status, err = repo.ReadCameraMotionStatus(ctx, p, id, token, r.UserAgent())
		cam["motion_paused"] = status.Paused
		cam["motion_active"] = status.Active
	} else {
		paused := action == "motion/stop"
		cam["motion_paused"] = paused
		err = repo.SetCameraMotionPaused(ctx, p, id, token, r.UserAgent(), paused)
	}
	switch {
	case err == nil:
		return cursedapi.Result{Code: "SUCCESS", Data: object{"cam": cam}}, nil
	case errors.Is(err, store.ErrTokenInvalid):
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.Is(err, store.ErrMotionCameraIneligible):
		return result, s.motionReadError(store.ErrCameraNotFound)
	case errors.Is(err, store.ErrCameraNotFound), errors.Is(err, store.ErrForbidden):
		return result, s.motionReadError(err)
	default:
		return result, s.sessionFailure("camera motion control")
	}
}
