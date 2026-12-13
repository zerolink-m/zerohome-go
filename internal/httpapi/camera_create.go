package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type cameraCreateRepository interface {
	CreateCameras(context.Context, store.Principal, []store.NewCamera, time.Time) ([]store.CameraMetadata, error)
}

func (s *server) serveCameraCreate(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraCreateRepository)
	if !ok || r.Method != http.MethodPost {
		return false
	}
	const base = "/v1/cams"
	path := strings.TrimRight(r.URL.Path, "/")
	if path != base && path != base+"/bulk" {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	if path != r.URL.Path {
		target := *r.URL
		target.Path, target.RawPath = path, strings.TrimRight(target.RawPath, "/")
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
	result, err := s.createCameras(r, repo, path == base+"/bulk")
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) createCameras(r *http.Request, repo cameraCreateRepository, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitCameraWrite(r, now); err != nil {
		return result, err
	}

	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	valid, failed, err := validateCameraWrites(s, data, bulk, partial, validateNewCamera)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if p.UserID <= 0 {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}

	rows := []store.CameraMetadata{}
	if len(valid) != 0 {
		rows, err = repo.CreateCameras(ctx, p, valid, now)
		if err != nil || len(rows) != len(valid) {
			return result, s.sessionFailure("create cameras")
		}
		for _, row := range rows {
			if row.Owner != p.UserID || row.CameraOwnerMetadata == nil {
				return result, s.sessionFailure("create cameras: invalid owner projection")
			}
		}
	}
	if !bulk {
		return cursedapi.Result{Code: "CREATED", Data: object{"cam": rows[0]}}, nil
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "CREATED", Data: object{"cams": rows}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_CREATED", Data: object{"cams": object{"succeeded": rows, "failed": failed}}}
	if len(rows) == 0 {
		return result, s.sessionError("269", "Validation error", nil)
	}
	return result, nil
}

func (s *server) limitCameraWrite(r *http.Request, now time.Time) error {
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.cameraWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	return nil
}

type cameraWriteFailure struct {
	Index int    `json:"id"`
	Error object `json:"error"`
}

func validateCameraWrites[T any](s *server, data object, bulk, partial bool, validate func(object) (T, object)) ([]T, []cameraWriteFailure, error) {
	if !bulk {
		raw, present := data["cam"]
		if !present {
			return nil, nil, s.authFieldError(invalidFields, "cam", missingObject())
		}
		props, ok := raw.(object)
		if !ok {
			return nil, nil, s.authFieldError(invalidFields, "cam", typeError("object", raw))
		}
		input, fields := validate(props)
		if len(fields) != 0 {
			return nil, nil, s.sessionError("269", invalidFields, object{"fields": fields})
		}
		return []T{input}, nil, nil
	}
	raw, present := data["cams"]
	if !present {
		return nil, nil, s.authFieldError(invalidFields, "cams", object{"error": "is required", "required": true, "type": "array"})
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, nil, s.authFieldError(invalidFields, "cams", typeError("array", raw))
	}
	if len(items) == 0 {
		return nil, nil, s.sessionError("073", "The request body is empty", nil)
	}
	if len(items) > store.MaxCameraCreateBulk {
		return nil, nil, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxCameraCreateBulk), itemField("fields", "cams", object{
			"error": "too many items", "type": "array", "max_length": store.MaxCameraCreateBulk, "actual_length": len(items),
		}))
	}
	valid := make([]T, 0, len(items))
	var failed []cameraWriteFailure
	for i, raw := range items {
		var input T
		var fields, itemError object
		if props, ok := raw.(object); ok {
			input, fields = validate(props)
			if len(fields) == 0 {
				valid = append(valid, input)
				continue
			}
			itemError = object{"error": "nested validation failed", "nested": fields}
		} else {
			itemError = typeError("object", raw)
			fields = object{"data": itemError}
		}
		if !partial {
			return nil, nil, s.authFieldError(invalidFields, "cams", object{
				"error": fmt.Sprintf("invalid item at index %d", i), "type": "array",
				"items": object{"index": i, "fields": itemError},
			})
		}
		failed = append(failed, cameraWriteFailure{i, object{"error": "Validation error", "fields": fields}})
	}
	return valid, failed, nil
}

// Do not echo rejected field values: camera URLs and paths, not just password
// fields, can contain credentials. Values are otherwise stored as supplied.
func validateNewCamera(props object) (store.NewCamera, object) {
	var input store.NewCamera
	fields := object{}
	required := func() object { return object{"error": "is required", "required": true} }
	text := func(key string, min, max int) *string {
		val, present := props[key]
		if !present || val == nil && min == 0 {
			if min != 0 {
				fields[key] = required()
			}
			return nil
		}
		s, ok := val.(string)
		n := utf8.RuneCountInString(s)
		switch {
		case !ok:
			fields[key] = typeError("string", val)
		case n < min:
			fields[key] = object{"error": "too short", "type": "string", "min_length": min, "actual_length": n}
		case n > max:
			fields[key] = object{"error": "too long", "type": "string", "max_length": max, "actual_length": n}
		default:
			return &s
		}
		return nil
	}
	for _, spec := range []struct {
		key      string
		out      *string
		min, max int
	}{
		{"name", &input.Name, 0, 255}, {"path", &input.Path, 0, 255},
		{"address", &input.Address, 1, 255}, {"username", &input.Username, 1, 255}, {"password", &input.Password, 1, 128},
	} {
		if value := text(spec.key, spec.min, spec.max); value != nil {
			*spec.out = *value
		}
	}
	input.ControlAddress = text("control_address", 0, 255)
	input.ControlUsername = text("control_username", 0, 255)
	input.ControlPassword = text("control_password", 0, 128)

	if raw, present := props["protocol"]; !present {
		fields["protocol"] = required()
	} else if raw != "rtsp" {
		fields["protocol"] = userPatchEnum("rtsp")
	} else {
		input.Protocol = "rtsp"
	}
	if raw := props["control_protocol"]; raw != nil {
		if raw == "onvif" {
			value := "onvif"
			input.ControlProtocol = &value
		} else {
			fields["control_protocol"] = userPatchEnum("onvif")
		}
	}

	port := func(key string, optional bool) *int64 {
		raw, present := props[key]
		if !present || raw == nil && optional {
			if !optional {
				fields[key] = required()
			}
			return nil
		}
		n, field := invitationWriteInputID(raw) // Pydantic coercive integer field.
		switch {
		case field != nil:
			delete(field, "value")
			fields[key] = field
		case n < 1:
			fields[key] = object{"error": "out of range", "min": 1}
		case n > 65535:
			fields[key] = object{"error": "out of range", "max": 65535}
		default:
			return &n
		}
		return nil
	}
	if value := port("port", false); value != nil {
		input.Port = *value
	}
	input.ControlPort = port("control_port", true)
	for key, dest := range map[string]*int64{"enabled": &input.Enabled, "notify": &input.Notify} {
		if raw := props[key]; raw != nil {
			n, field := invitationWriteInputID(raw)
			_, isString := raw.(string) // Literal[0, 1] does not coerce strings, unlike ports.
			if isString || field != nil || n < 0 || n > 1 {
				fields[key] = userPatchEnum("0 or 1")
			} else {
				*dest = n
			}
		}
	}
	for key := range props {
		switch key {
		case "name", "enabled", "notify", "protocol", "address", "port", "path", "username", "password",
			"control_protocol", "control_address", "control_port", "control_username", "control_password":
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	return input, fields
}
