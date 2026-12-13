package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type cameraPatchRepository interface {
	PatchCamera(context.Context, store.Principal, int64, store.CameraPatch, time.Time) (store.CameraMetadata, bool, error)
}

func (s *server) registerCameraPatchCodes() error {
	if _, err := s.api.Profile.Register("RECORDING_NOT_ALLOWED", "386", "Recording is not allowed for this camera.", http.StatusForbidden); err != nil {
		return err
	}
	_, err := s.api.Profile.Register("IMPORTED_CAMERA_READ_ONLY", "399", "The imported camera is read-only.", http.StatusBadRequest)
	return err
}

func (s *server) serveCameraPatch(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraPatchRepository)
	if !ok || r.Method != http.MethodPatch {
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
	result, err := s.patchCamera(r, repo, rawID)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchCamera(r *http.Request, repo cameraPatchRepository, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitCameraWrite(r, now); err != nil {
		return result, err
	}
	patch, err := s.readCameraPatch(r)
	if err != nil {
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
	row, changed, err := repo.PatchCamera(ctx, p, id, patch, now)
	switch {
	case errors.Is(err, store.ErrCameraNotFound):
		return result, s.sessionError("215", "Camera not found", nil)
	case errors.Is(err, store.ErrCameraNotManageable), errors.Is(err, store.ErrForbidden):
		return result, s.sessionError("189", "Изменение камеры доступно только владельцу или admin", nil)
	case errors.Is(err, store.ErrImportedCameraReadOnly):
		return result, s.sessionError("399", "Импортированная камера доступна только для чтения", nil)
	case errors.Is(err, store.ErrCameraRecordingNotAllowed):
		return result, s.sessionError("386", "У пользователя не включён флаг allowrecord", nil)
	case errors.Is(err, store.ErrInvalidCameraPatch):
		return result, s.sessionError("269", invalidFields, nil)
	case err != nil:
		return result, s.sessionFailure("patch camera")
	}
	if row.ID != id || row.Owner <= 0 || (p.Role != "admin" && row.Owner != p.UserID) || row.CameraOwnerMetadata == nil {
		return result, s.sessionFailure("patch camera: invalid owner projection")
	}
	result.Code = "NOT_CHANGED"
	if changed {
		result.Code = "EDITED"
	}
	result.Data = object{"cam": row}
	return result, nil
}

func (s *server) readCameraPatch(r *http.Request) (store.CameraPatch, error) {
	var patch store.CameraPatch
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return patch, err
	}
	raw, present := data["cam"]
	if !present {
		return patch, s.authFieldError(invalidFields, "cam", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return patch, s.authFieldError(invalidFields, "cam", typeError("object", raw))
	}
	flags := map[string]*bool{
		"enabled": &patch.Disable, "notify": &patch.DisableNotification, "record": &patch.DisableRecording,
		"onvif_enabled": &patch.DisableONVIF, "onvif_snapshot_enabled": &patch.DisableONVIFSnapshot, "onvif_ptz_enabled": &patch.DisableONVIFPTZ,
	}
	fields := object{}
	// Never echo input values from a camera payload: even paths and addresses
	// can carry credentials.
	for key, value := range props {
		if flag := flags[key]; flag != nil {
			if cameraFlagOff(value) {
				*flag = true
			} else {
				fields[key] = object{"error": "only explicit off (0 or false) is supported by metadata-only camera PATCH"}
			}
			continue
		}
		switch key {
		case "name":
			name, ok := value.(string)
			if !ok {
				fields[key] = typeError("string", value)
			} else if size := utf8.RuneCountInString(name); size > 255 {
				fields[key] = object{"error": "too long", "type": "string", "max_length": 255, "actual_length": size}
			} else {
				patch.Name = &name
			}
		case "protocol", "address", "port", "path", "username", "password", "control_protocol", "control_address",
			"control_port", "control_username", "control_password", "record_type", "record_metadata":
			fields[key] = object{"error": "not supported by metadata-only camera PATCH"}
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	if len(fields) != 0 {
		return store.CameraPatch{}, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return patch, nil
}

func cameraFlagOff(value any) bool {
	switch v := value.(type) {
	case bool:
		return !v
	case json.Number:
		// Use the exact JSON value instead of treating an underflowing nonzero
		// number as an explicit zero after float rounding.
		mantissa := strings.SplitN(strings.ToLower(v.String()), "e", 2)[0]
		return strings.Trim(mantissa, "-0.") == ""
	default:
		return false
	}
}
