package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type switchWriteRepository interface {
	PatchSwitches(context.Context, store.Principal, []store.SwitchEdit, bool, time.Time) ([]store.SwitchPatchResult, error)
	PatchSwitch(context.Context, store.Principal, int64, store.SwitchPatch, time.Time) (store.SwitchMetadata, bool, error)
}

func (s *server) serveSwitchWrite(w http.ResponseWriter, r *http.Request) bool {
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	var action func() (cursedapi.Result, error)
	switch r.Method {
	case http.MethodPost:
		if raw, ok := strings.CutPrefix(path, "/v1/switches/"); ok && s.switchControl != nil && r.URL.EscapedPath() == r.URL.Path {
			if id, ok := strings.CutSuffix(raw, "/state"); ok && id != "" && !strings.ContainsRune(id, '/') {
				action = func() (cursedapi.Result, error) { return s.commandSwitch(r, id) }
				break
			}
		}
		repo, ok := s.sessions.(switchCreateRepository)
		if !ok || path != "/v1/switches" && path != "/v1/switches/bulk" {
			return false
		}
		action = func() (cursedapi.Result, error) { return s.createSwitches(r, repo, path == "/v1/switches/bulk") }
	case http.MethodPatch:
		rawID, ok := strings.CutPrefix(path, "/v1/switches/")
		rawID, bulk := strings.CutPrefix(rawID, "bulk/")
		repo, supported := s.sessions.(switchWriteRepository)
		if !ok || rawID == "" || strings.ContainsRune(rawID, '/') || !supported {
			return false
		}
		action = func() (cursedapi.Result, error) { return s.patchSwitch(r, repo, rawID, bulk) }
	default:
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
	result, err := action()
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchSwitch(r *http.Request, repo switchWriteRepository, rawID string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitSwitchWrite(r, now); err != nil {
		return result, err
	}
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	var patch store.SwitchPatch
	var patches []store.SwitchPatch
	var invalid []object
	if bulk {
		patches, invalid, err = readSwitchBatch(s, data, partial, validateSwitchPatch)
	} else {
		patch, err = readSwitchInput(s, data, validateSwitchPatch)
	}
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
		if len(ids) != len(patches) {
			return result, s.authFieldError(invalidFields, "switches", object{"error": "length must match the number of ids in the path", "type": "array", "actual_length": len(patches), "value": len(ids)})
		}
		return s.patchSwitchBatch(ctx, repo, p, ids, patches, invalid, partial, now)
	}
	path := object{}
	id := parseItemPathInt(path, "switch_id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}

	row, changed, err := repo.PatchSwitch(ctx, p, id, patch, now)
	if err != nil {
		return result, s.switchPatchError(err)
	}
	if row.ID != id || row.Owner <= 0 || p.Role != "admin" && row.Owner != p.UserID || row.Notify == nil {
		return result, s.sessionFailure("patch switch: invalid owner projection")
	}
	result.Code = "NOT_CHANGED"
	if changed {
		result.Code = "EDITED"
	}
	result.Data = object{"switch": row}
	return result, nil
}

func (s *server) limitSwitchWrite(r *http.Request, now time.Time) error {
	const capacity, refill = 20., 20. / 60.
	if remaining, retry := s.switchWriteLimit.take(s.clientIP(r), now, capacity, refill); retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	return nil
}

func switchPatchFailure(err error) (code, detail string) {
	switch {
	case errors.Is(err, store.ErrSwitchNotFound):
		return "215", "Устройство не найдено"
	case errors.Is(err, store.ErrSwitchNotManageable):
		return "189", "Изменение устройства доступно только владельцу или admin"
	case errors.Is(err, store.ErrSwitchSynced):
		return "189", "Синхронизированный выключатель доступен только для чтения и управления"
	default:
		return "", ""
	}
}

func (s *server) switchPatchError(err error) error {
	if code, detail := switchPatchFailure(err); code != "" {
		return s.sessionError(code, detail, nil)
	}
	if errors.Is(err, store.ErrInvalidSwitchPatch) {
		return s.sessionError("269", invalidFields, nil)
	}
	return s.switchReadError(err)
}

func readSwitchInput[T any](s *server, data object, validate func(object) (T, object)) (T, error) {
	var zero T
	raw, present := data["switch"]
	if !present {
		return zero, s.authFieldError(invalidFields, "switch", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return zero, s.authFieldError(invalidFields, "switch", typeError("object", raw))
	}
	input, fields := validate(props)
	if len(fields) != 0 {
		return zero, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return input, nil
}

func validateSwitchPatch(props object) (store.SwitchPatch, object) {
	var patch store.SwitchPatch
	fields := object{}
	for key, value := range props {
		if value == nil && (key == "name" || key == "enabled" || key == "notify") {
			fields[key] = object{"error": "Value error, null is not allowed for this field", "value": nil}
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
		case "enabled", "notify":
			n, invalid := invitationWriteInputID(value)
			_, isString := value.(string)
			switch {
			case invalid != nil || isString || n < 0 || n > 1:
				fields[key] = userPatchEnum("0")
			case n == 1:
				fields[key] = object{"error": "activation is not supported by metadata-only switch PATCH"}
			case key == "enabled":
				patch.Disable = true
			default:
				patch.DisableNotification = true
			}
		case "control_protocol", "control_metadata":
			fields[key] = object{"error": "not supported by metadata-only switch PATCH"}
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	return patch, fields
}

func readSwitchBatch[T any](s *server, data object, partial bool, validate func(object) (T, object)) ([]T, []object, error) {
	const key = "switches"
	raw, present := data[key]
	if !present {
		return nil, nil, s.authFieldError(invalidFields, key, object{"error": "is required", "required": true, "type": "array"})
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, nil, s.authFieldError(invalidFields, key, typeError("array", raw))
	}
	if len(items) == 0 {
		return nil, nil, s.sessionError("073", "The request body is empty", nil)
	}
	if len(items) > store.MaxSwitchBulk {
		return nil, nil, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxSwitchBulk), itemField("fields", key, object{
			"error": "too many items", "type": "array", "max_length": store.MaxSwitchBulk, "actual_length": len(items),
		}))
	}
	inputs := make([]T, len(items))
	invalid := make([]object, len(items))
	for i, raw := range items {
		var fields, detail object
		if props, ok := raw.(object); ok {
			inputs[i], fields = validate(props)
			if len(fields) == 0 {
				continue
			}
			detail = object{"error": "nested validation failed", "nested": fields}
		} else {
			detail = typeError("object", raw)
			addAuthSafeValue(detail, raw)
			fields = object{"data": detail}
		}
		if !partial {
			return nil, nil, s.authFieldError(invalidFields, key, object{
				"error": fmt.Sprintf("invalid item at index %d", i), "type": "array",
				"items": object{"index": i, "fields": detail},
			})
		}
		invalid[i] = object{"error": "Validation error", "fields": fields}
	}
	return inputs, invalid, nil
}

func (s *server) patchSwitchBatch(ctx context.Context, repo switchWriteRepository, p store.Principal, ids []int64, patches []store.SwitchPatch, invalid []object, partial bool, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	valid := make([]store.SwitchEdit, 0, len(ids))
	for i, id := range ids {
		if invalid[i] == nil {
			valid = append(valid, store.SwitchEdit{ID: id, Patch: patches[i]})
		}
	}
	var rows []store.SwitchPatchResult
	if len(valid) > 0 {
		var err error
		rows, err = repo.PatchSwitches(ctx, p, valid, partial, now)
		if err != nil {
			return result, s.switchPatchError(err)
		}
		if len(rows) != len(valid) {
			return result, s.sessionFailure("incomplete switch patch results")
		}
	}
	succeeded := make([]store.SwitchMetadata, 0, len(valid))
	failed := make([]object, 0)
	common := ""
	for i, id := range ids {
		failure, cause := invalid[i], "269"
		if failure == nil {
			item := rows[0]
			rows = rows[1:]
			if item.Err == nil {
				row := item.Switch
				if row.ID != id || row.Owner <= 0 || p.Role != "admin" && row.Owner != p.UserID || row.Notify == nil {
					return result, s.sessionFailure("invalid switch patch projection")
				}
				succeeded = append(succeeded, row)
				continue
			}
			code, detail := switchPatchFailure(item.Err)
			if !partial || code == "" {
				return result, s.switchPatchError(item.Err)
			}
			cause = code
			failure = object{"error": detail}
		}
		if common == "" {
			common = cause
		} else if common != cause {
			common = "269"
		}
		failed = append(failed, object{"id": id, "error": failure})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "EDITED", Data: object{"switches": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_EDITED", Data: object{"switches": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.sessionError(common, failed[0]["error"].(object)["error"].(string), nil)
	}
	return result, nil
}
