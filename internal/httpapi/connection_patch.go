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

type connectionPatchRepository interface {
	PatchConnections(context.Context, store.Principal, []store.ConnectionEdit, bool, time.Time) ([]store.ConnectionPatchResult, error)
	PatchConnection(context.Context, store.Principal, int64, store.ConnectionPatch, time.Time) (store.ConnectionMetadata, bool, error)
}

func (s *server) serveConnectionPatch(w http.ResponseWriter, r *http.Request, limit *pointLimiter) bool {
	repo, ok := s.sessions.(connectionPatchRepository)
	if !ok || r.Method != http.MethodPatch {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/connections/")
	rawID, bulk := strings.CutPrefix(rawID, "bulk/")
	if !ok || rawID == "" || !bulk && rawID == "bulk" || strings.ContainsRune(rawID, '/') {
		return false
	}
	return s.serveLimitedWrite(w, r, limit, path, trailingSlash, func(now time.Time) (cursedapi.Result, error) {
		return s.patchConnection(r, repo, rawID, bulk, now)
	})
}

func (s *server) serveLimitedWrite(w http.ResponseWriter, r *http.Request, limit *pointLimiter, path string, trailingSlash bool, write func(time.Time) (cursedapi.Result, error)) bool {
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
	const capacity, refill = 10., 10. / 60.
	now := s.now()
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		writeLimitHeaders(w.Header(), now, remaining, retry, capacity, refill)
		s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil))
		return true
	}
	result, err := write(now)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchConnection(r *http.Request, repo connectionPatchRepository, rawID string, bulk bool, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	var patch store.ConnectionPatch
	var patches []store.ConnectionPatch
	var invalid []object
	if bulk {
		patches, invalid, err = s.readConnectionEdits(data, partial)
	} else {
		patch, err = s.readConnectionPatch(data)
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
		ids, err := s.parseConnectionBulkIDs(rawID)
		if err != nil {
			return result, err
		}
		if len(ids) != len(patches) {
			return result, s.authFieldError(invalidFields, "connections", object{"error": "length must match the number of ids in the path",
				"type": "array", "actual_length": len(patches), "value": len(ids)})
		}
		return s.patchConnectionBatch(ctx, repo, p, ids, patches, invalid, partial, now)
	}
	paths := object{}
	id := parseItemPathInt(paths, "connection_id", rawID)
	if len(paths) != 0 {
		return result, s.sessionError("269", "Request validation failed", object{"path": paths})
	}
	row, changed, err := repo.PatchConnection(ctx, p, id, patch, now)
	if err != nil {
		return result, s.connectionPatchError(err)
	}
	if row.ID != id || row.UID <= 0 || p.Role != "admin" && row.UID != p.UserID || !patch.MatchesReplacement(p, row, changed) {
		return result, s.sessionFailure("patch connection: invalid owner projection")
	}
	result.Code = "NOT_CHANGED"
	if changed {
		result.Code = "EDITED"
	}
	result.Data = object{"connection": row.ForPrincipal(p)}
	return result, nil
}

func (s *server) connectionPatchError(err error) error {
	switch {
	case errors.Is(err, store.ErrConnectionNotFound), errors.Is(err, store.ErrForbidden):
		return s.connectionReadError(err)
	case errors.Is(err, store.ErrConnectionNotManageable):
		return s.sessionError("189", "Изменение соединения доступно только владельцу или admin", nil)
	case errors.Is(err, store.ErrConnectionKeyUnavailable):
		return s.sessionError("373", "Secure credential storage is unavailable", nil)
	case errors.Is(err, store.ErrConnectionPatchLocked):
		return s.sessionError("307", "Credential replacement requires a disabled connection", nil)
	case errors.Is(err, store.ErrInvalidConnectionPatch):
		return s.sessionError("269", invalidFields, nil)
	default:
		return s.sessionFailure("patch connection metadata")
	}
}

func (s *server) readConnectionPatch(data object) (store.ConnectionPatch, error) {
	var patch store.ConnectionPatch
	raw, present := data["connection"]
	if !present {
		return patch, s.authFieldError(invalidFields, "connection", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return patch, s.authFieldError(invalidFields, "connection", typeError("object", raw))
	}
	patch, fields := validateConnectionPatch(props, true)
	if len(fields) != 0 {
		return store.ConnectionPatch{}, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return patch, nil
}

func validateConnectionPatch(props object, allowCredentials bool) (store.ConnectionPatch, object) {
	var patch store.ConnectionPatch
	fields := object{}
	for key, value := range props {
		switch key {
		case "name":
			name, ok := value.(string)
			size := utf8.RuneCountInString(name)
			switch {
			case value == nil:
				fields[key] = object{"error": "Value error, null is not allowed for this field", "value": nil}
			case !ok:
				fields[key] = typeError("string", value)
			case size == 0:
				fields[key] = object{"error": "too short", "type": "string", "min_length": 1, "actual_length": 0}
			case size > store.MaxConnectionNameLength:
				fields[key] = object{"error": "too long", "type": "string", "max_length": store.MaxConnectionNameLength, "actual_length": size}
			default:
				patch.Name = &name
			}
		case "meta":
			if allowCredentials {
				meta, _ := value.(object)
				if patch.ReplaceCredentials(meta) != nil {
					fields[key] = object{"error": "invalid provider metadata"}
				}
				continue
			}
			fallthrough
		case "provider", "enabled", "credentials":
			fields[key] = object{"error": "not supported by metadata-only connection PATCH"}
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	return patch, fields
}

func (s *server) readConnectionEdits(data object, partial bool) ([]store.ConnectionPatch, []object, error) {
	const key = "connections"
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
	if len(items) > store.MaxConnectionBulk {
		return nil, nil, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxConnectionBulk), itemField("fields", key, object{
			"error": "too many items", "type": "array", "max_length": store.MaxConnectionBulk, "actual_length": len(items),
		}))
	}
	patches := make([]store.ConnectionPatch, len(items))
	invalid := make([]object, len(items))
	for i, raw := range items {
		var fields, detail object
		if props, ok := raw.(object); ok {
			patches[i], fields = validateConnectionPatch(props, false)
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
	return patches, invalid, nil
}

func (s *server) patchConnectionBatch(ctx context.Context, repo connectionPatchRepository, p store.Principal, ids []int64, patches []store.ConnectionPatch, invalid []object, partial bool, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	valid := make([]store.ConnectionEdit, 0, len(ids))
	for i, id := range ids {
		if invalid[i] == nil {
			valid = append(valid, store.ConnectionEdit{ID: id, Patch: patches[i]})
		}
	}
	var rows []store.ConnectionPatchResult
	if len(valid) > 0 {
		var err error
		rows, err = repo.PatchConnections(ctx, p, valid, partial, now)
		if err != nil {
			return result, s.connectionPatchError(err)
		}
		if len(rows) != len(valid) {
			return result, s.sessionFailure("incomplete connection patch results")
		}
	}
	succeeded := make([]store.ConnectionMetadata, 0, len(valid))
	failed := make([]object, 0)
	common := ""
	for i, id := range ids {
		failure, cause := invalid[i], "269"
		if failure == nil {
			item := rows[0]
			rows = rows[1:]
			if item.Err == nil {
				row := item.Connection
				if row.ID != id || row.UID <= 0 || p.Role != "admin" && row.UID != p.UserID {
					return result, s.sessionFailure("invalid connection patch projection")
				}
				succeeded = append(succeeded, row.ForPrincipal(p))
				continue
			}
			mapped := s.connectionPatchError(item.Err)
			if !partial || !errors.Is(item.Err, store.ErrConnectionNotFound) && !errors.Is(item.Err, store.ErrConnectionNotManageable) {
				return result, mapped
			}
			action := mapped.(*cursedapi.Error)
			cause = s.api.Profile.Code(action.Name).Number
			failure = object{"error": action.Detail}
		}
		if common == "" {
			common = cause
		} else if common != cause {
			common = "269"
		}
		failed = append(failed, object{"id": id, "error": failure})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "EDITED", Data: object{"connections": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_EDITED", Data: object{"connections": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.sessionError(common, failed[0]["error"].(object)["error"].(string), nil)
	}
	return result, nil
}
