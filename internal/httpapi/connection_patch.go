package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type connectionPatchRepository interface {
	PatchConnection(context.Context, store.Principal, int64, store.ConnectionPatch, time.Time) (store.ConnectionMetadata, bool, error)
}

func (s *server) serveConnectionPatch(w http.ResponseWriter, r *http.Request, limit *pointLimiter) bool {
	repo, ok := s.sessions.(connectionPatchRepository)
	if !ok || r.Method != http.MethodPatch {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/connections/")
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
	const capacity, refill = 10., 10. / 60.
	now := s.now()
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		writeLimitHeaders(w.Header(), now, remaining, retry, capacity, refill)
		s.writeSessionItems(w, r, cursedapi.Result{}, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil))
		return true
	}
	result, err := s.patchConnection(r, repo, rawID, now)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchConnection(r *http.Request, repo connectionPatchRepository, rawID string, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	patch, err := s.readConnectionPatch(r)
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
	paths := object{}
	id := parseItemPathInt(paths, "connection_id", rawID)
	if len(paths) != 0 {
		return result, s.sessionError("269", "Request validation failed", object{"path": paths})
	}
	row, changed, err := repo.PatchConnection(ctx, p, id, patch, now)
	switch {
	case errors.Is(err, store.ErrConnectionNotFound), errors.Is(err, store.ErrForbidden):
		return result, s.connectionReadError(err)
	case errors.Is(err, store.ErrConnectionNotManageable):
		return result, s.sessionError("189", "Изменение соединения доступно только владельцу или admin", nil)
	case errors.Is(err, store.ErrInvalidConnectionPatch):
		return result, s.sessionError("269", invalidFields, nil)
	case err != nil:
		return result, s.sessionFailure("patch connection metadata")
	}
	if row.ID != id || row.UID <= 0 || p.Role != "admin" && row.UID != p.UserID {
		return result, s.sessionFailure("patch connection: invalid owner projection")
	}
	result.Code = "NOT_CHANGED"
	if changed {
		result.Code = "EDITED"
	}
	result.Data = object{"connection": row.ForPrincipal(p)}
	return result, nil
}

func (s *server) readConnectionPatch(r *http.Request) (store.ConnectionPatch, error) {
	var patch store.ConnectionPatch
	// The pinned single-object handler validates options but never uses partial execution.
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return patch, err
	}
	raw, present := data["connection"]
	if !present {
		return patch, s.authFieldError(invalidFields, "connection", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return patch, s.authFieldError(invalidFields, "connection", typeError("object", raw))
	}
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
		case "provider", "meta", "enabled", "credentials":
			fields[key] = object{"error": "not supported by metadata-only connection PATCH"}
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	if len(fields) != 0 {
		return store.ConnectionPatch{}, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return patch, nil
}
