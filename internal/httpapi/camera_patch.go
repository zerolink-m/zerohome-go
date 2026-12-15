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

type cameraBulkPatchRepository interface {
	PatchCameras(context.Context, store.Principal, []store.CameraPatchItem, bool, time.Time) ([]store.CameraPatchResult, error)
}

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
	rawID, bulk := strings.CutPrefix(rawID, "bulk/")
	if !ok || rawID == "" || !bulk && rawID == "bulk" || strings.ContainsRune(rawID, '/') {
		return false
	}
	if _, ok := repo.(cameraBulkPatchRepository); bulk && !ok {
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
	result, err := s.patchCamera(r, repo, rawID, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchCamera(r *http.Request, repo cameraPatchRepository, rawID string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitCameraWrite(r, now); err != nil {
		return result, err
	}
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	patches, invalid, err := validateCameraWrites(s, data, bulk, partial, validateCameraPatch)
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
	if bulk {
		ids, err := s.parseBulkSessionIDs(rawID)
		if err != nil {
			return result, err
		}
		if n := len(patches) + len(invalid); n != len(ids) {
			return result, s.authFieldError(invalidFields, "cams", object{"error": "length must match the number of ids", "type": "array", "max_length": len(ids), "actual_length": n})
		}
		return s.patchCameras(ctx, repo.(cameraBulkPatchRepository), p, ids, patches, invalid, partial, now)
	}
	path := object{}
	id := parseItemPathInt(path, "id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}
	row, changed, err := repo.PatchCamera(ctx, p, id, patches[0], now)
	if err != nil {
		return result, s.cameraPatchFailure(err)
	}
	if !validCameraPatchRow(row, id, p) {
		return result, s.sessionFailure("patch camera: invalid owner projection")
	}
	result.Code = "NOT_CHANGED"
	if changed {
		result.Code = "EDITED"
	}
	result.Data = object{"cam": row}
	return result, nil
}

func validCameraPatchRow(row store.CameraMetadata, id int64, p store.Principal) bool {
	return id > 0 && row.ID == id && row.Owner > 0 && (p.Role == "admin" || row.Owner == p.UserID) && row.CameraOwnerMetadata != nil
}

func cameraPatchCause(err error) (string, string) {
	switch {
	case errors.Is(err, store.ErrTokenInvalid):
		return "167", "Токен невалиден или отозван"
	case errors.Is(err, store.ErrCameraNotFound):
		return "215", "Camera not found"
	case errors.Is(err, store.ErrCameraNotManageable), errors.Is(err, store.ErrForbidden):
		return "189", "Изменение камеры доступно только владельцу или admin"
	case errors.Is(err, store.ErrImportedCameraReadOnly):
		return "399", "Импортированная камера доступна только для чтения"
	case errors.Is(err, store.ErrCameraRecordingNotAllowed):
		return "386", "У пользователя не включён флаг allowrecord"
	case errors.Is(err, store.ErrInvalidCameraPatch):
		return "269", invalidFields
	default:
		return "", ""
	}
}

func (s *server) cameraPatchFailure(err error) error {
	code, message := cameraPatchCause(err)
	if code == "" {
		return s.sessionFailure("patch camera")
	}
	return s.sessionError(code, message, nil)
}

func (s *server) patchCameras(ctx context.Context, repo cameraBulkPatchRepository, p store.Principal, ids []int64, patches []store.CameraPatch, invalid []cameraWriteFailure, partial bool, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	// Keep invalid slots in the response order, never in the write set.
	invalidAt := make(map[int]object, len(invalid))
	for _, v := range invalid {
		invalidAt[v.Index] = v.Error
	}
	items := make([]store.CameraPatchItem, 0, len(patches))
	for i, id := range ids {
		if invalidAt[i] == nil {
			items = append(items, store.CameraPatchItem{ID: id, Patch: patches[len(items)]})
		}
	}
	var applied []store.CameraPatchResult
	if len(items) > 0 {
		var err error
		applied, err = repo.PatchCameras(ctx, p, items, partial, now)
		if err != nil {
			return result, s.cameraPatchFailure(err)
		}
		if len(applied) != len(items) {
			return result, s.sessionFailure("patch cameras: invalid result count")
		}
	}
	succeeded := make([]store.CameraMetadata, 0, len(applied))
	var failed []object
	var first error
	j := 0
	for i, id := range ids {
		failure, code := invalidAt[i], "269"
		if failure == nil {
			item := applied[j]
			j++
			if item.ID != id {
				return result, s.sessionFailure("patch cameras: unexpected result ID")
			}
			if item.Err == nil {
				if !validCameraPatchRow(item.Camera, id, p) {
					return result, s.sessionFailure("patch cameras: invalid owner projection")
				}
				succeeded = append(succeeded, item.Camera)
				continue
			}
			var message string
			code, message = cameraPatchCause(item.Err)
			if !partial || code == "" {
				return result, s.cameraPatchFailure(item.Err)
			}
			failure = object{"error": message}
		}
		if first == nil {
			first = s.sessionError(code, failure["error"].(string), nil)
		}
		failed = append(failed, object{"id": id, "error": failure})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "EDITED", Data: object{"cams": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_EDITED", Data: object{"cams": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, first
	}
	return result, nil
}

func validateCameraPatch(props object) (store.CameraPatch, object) {
	var patch store.CameraPatch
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
		case "address", "path", "username", "password":
			v, ok := value.(string)
			if !ok {
				fields[key] = typeError("string", value)
				continue
			}
			switch key {
			case "address":
				patch.Address = &v
			case "path":
				patch.Path = &v
			case "username":
				patch.Username = &v
			case "password":
				patch.Password = &v
			}
		case "port":
			n, ok := value.(json.Number)
			port, err := n.Int64()
			if !ok || err != nil {
				fields[key] = object{"error": "expected integer port"}
			} else {
				patch.Port = &port
			}
		case "protocol", "control_protocol", "control_address",
			"control_port", "control_username", "control_password", "record_type", "record_metadata":
			fields[key] = object{"error": "not supported by metadata-only camera PATCH"}
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	for _, key := range patch.InvalidSourceFields() {
		fields[key] = object{"error": "invalid camera source field"}
	}
	if len(fields) != 0 {
		return store.CameraPatch{}, fields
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
