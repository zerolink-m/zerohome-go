package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type pushSettingsRepository interface {
	GetOrPatchPushSettings(context.Context, store.Principal, string, int64, store.PushSettingsPatch, time.Time) (store.PushSettings, bool, error)
}

func (s *server) servePushSettings(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(pushSettingsRepository)
	if !ok || (r.Method != http.MethodGet && r.Method != http.MethodPatch) {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/")
	if !ok {
		return false
	}
	deviceType, rest, _ := strings.Cut(path, "/")
	rawID, suffix, _ := strings.Cut(rest, "/")
	if (deviceType != "cams" && deviceType != "switches") || rawID == "" || suffix != "push_settings" {
		return false
	}
	result, err := s.pushSettings(r, repo, deviceType, rawID)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) pushSettings(r *http.Request, repo pushSettingsRepository, deviceType, rawID string) (result cursedapi.Result, err error) {
	now := s.now()
	limit, capacity := &s.pushSettingsReadLimit, 60.
	if r.Method == http.MethodPatch {
		limit, capacity = &s.pushSettingsWriteLimit, 20.
	}
	refill := capacity / 60.
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}

	var patch store.PushSettingsPatch
	if r.Method == http.MethodPatch {
		// The Python PATCH dependency order validates the single body before auth.
		patch, err = s.parsePushSettingsPatch(r)
		if err != nil {
			return result, err
		}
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
	pathField, notFound, forbidden := "cam_id", "Камера не найдена", "Нет доступа к этой камере"
	if deviceType == "switches" {
		pathField, notFound, forbidden = "switch_id", "Устройство не найдено", "Нет доступа к этому устройству"
	}
	paths := cursedapi.Record{}
	deviceID := parseItemPathInt(paths, pathField, rawID)
	if len(paths) != 0 {
		delete(paths[pathField].(cursedapi.Record), "value")
		return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}
	settings, changed, err := repo.GetOrPatchPushSettings(ctx, p, deviceType, deviceID, patch, s.now())
	switch {
	case errors.Is(err, store.ErrPushDeviceNotFound):
		return result, s.sessionError("215", notFound, nil)
	case errors.Is(err, store.ErrForbidden):
		return result, s.sessionError("189", forbidden, nil)
	case errors.Is(err, store.ErrInvalidPushSettingsPatch):
		return result, s.authFieldError(invalidFields, "push_settings", object{"error": "invalid preferences"})
	case err != nil:
		return result, s.sessionFailure("access push settings")
	}
	code := "SUCCESS"
	if r.Method == http.MethodPatch {
		code = "NOT_CHANGED"
		if changed {
			code = "EDITED"
		}
	}
	return cursedapi.Result{Code: code, Data: object{"push_settings": settings}}, nil
}

func (s *server) parsePushSettingsPatch(r *http.Request) (store.PushSettingsPatch, error) {
	const key = "push_settings"
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		// The shared envelope parser can echo invalid query and header text.
		// Redact that text here as well as input values rejected below.
		var actionErr *cursedapi.Error
		if errors.As(err, &actionErr) {
			for section, field := range map[string]string{"query": "partial_allowed", "headers": "Content-Type"} {
				if fields, ok := actionErr.Data[section].(cursedapi.Record); ok {
					if detail, ok := fields[field].(cursedapi.Record); ok {
						delete(detail, "value")
					}
				}
			}
		}
		return nil, err
	}
	raw, present := data[key]
	if !present {
		return nil, s.authFieldError(invalidFields, key, missingObject())
	}
	item, ok := raw.(object)
	if !ok {
		return nil, s.authFieldError(invalidFields, key, typeError("object", raw))
	}
	patch := make(store.PushSettingsPatch, len(item))
	fields := object{}
	for name, raw := range item {
		flag, known := store.PushSettingKind(name)
		if !known {
			// Unknown keys can themselves contain credentials; do not reflect them.
			fields[key] = object{"error": "unknown field", "unknown": true}
			continue
		}
		if raw == nil {
			fields[name] = object{"error": "Value error, null is not allowed for this field", "value": nil}
			continue
		}
		value, field := pushSettingValue(raw, flag)
		if field != nil {
			fields[name] = field
			continue
		}
		patch[name] = value
	}
	if len(fields) != 0 {
		return nil, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return patch, nil
}

func pushSettingValue(raw any, flag bool) (float64, object) {
	kind := "float"
	if flag {
		kind = "int"
	}
	var value float64
	var err error
	switch v := raw.(type) {
	case bool:
		if v {
			value = 1
		}
	case json.Number:
		value, err = v.Float64()
	case string:
		text := strings.TrimSpace(v)
		if flag && !sessionItemPathInt.MatchString(text) || strings.ContainsAny(text, "xX") {
			return 0, typeError(kind, raw)
		}
		value, err = strconv.ParseFloat(text, 64)
	default:
		return 0, typeError(kind, raw)
	}
	if err != nil || math.IsNaN(value) {
		return 0, typeError(kind, raw)
	}
	if flag && value != math.Trunc(value) {
		return 0, object{"error": "Input should be a valid integer, got a number with a fractional part", "type": "int"}
	}
	if value < 0 {
		return 0, object{"error": "out of range", "min": 0}
	}
	if value > 1 {
		return 0, object{"error": "out of range", "max": 1}
	}
	return value, nil
}
