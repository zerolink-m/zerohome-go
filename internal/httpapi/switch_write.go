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

type switchWriteRepository interface {
	PatchSwitch(context.Context, store.Principal, int64, store.SwitchPatch, time.Time) (store.SwitchMetadata, bool, error)
}

func (s *server) serveSwitchWrite(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPatch {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/switches/")
	if !ok || rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}
	repo, ok := s.sessions.(switchWriteRepository)
	if !ok {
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
	result, err := s.patchSwitch(r, repo, rawID)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchSwitch(r *http.Request, repo switchWriteRepository, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitSwitchWrite(r, now); err != nil {
		return result, err
	}
	patch, err := s.readSwitchPatch(r)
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
	id := parseItemPathInt(path, "switch_id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}

	row, changed, err := repo.PatchSwitch(ctx, p, id, patch, now)
	switch {
	case errors.Is(err, store.ErrSwitchNotManageable):
		return result, s.sessionError("189", "Изменение устройства доступно только владельцу или admin", nil)
	case errors.Is(err, store.ErrSwitchSynced):
		return result, s.sessionError("189", "Синхронизированный выключатель доступен только для чтения и управления", nil)
	case errors.Is(err, store.ErrInvalidSwitchPatch):
		return result, s.sessionError("269", invalidFields, nil)
	case err != nil:
		return result, s.switchReadError(err)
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

func (s *server) readSwitchPatch(r *http.Request) (store.SwitchPatch, error) {
	var patch store.SwitchPatch
	// Single PATCH is atomic; the validated partial_allowed option does not
	// select bulk execution, matching the reference's single-body route.
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return patch, err
	}
	raw, present := data["switch"]
	if !present {
		return patch, s.authFieldError(invalidFields, "switch", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return patch, s.authFieldError(invalidFields, "switch", typeError("object", raw))
	}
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
	if len(fields) != 0 {
		return store.SwitchPatch{}, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return patch, nil
}
