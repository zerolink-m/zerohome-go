package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type runtimePatchRepository interface {
	PatchGlobalSetting(context.Context, store.Principal, string, json.RawMessage, time.Time) (store.GlobalSetting, int64, error)
}

func (s *server) serveRuntimePatch(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPatch {
		return false
	}
	repo, ok := s.sessions.(runtimePatchRepository)
	if !ok {
		return false
	}
	key, ok := strings.CutPrefix(r.URL.Path, "/v1/global_settings/")
	if !ok || key == "" || strings.ContainsRune(key, '/') {
		return false
	}
	result, err := s.patchRuntime(r, repo, key)
	if err == nil {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchRuntime(r *http.Request, repo runtimePatchRepository, key string) (cursedapi.Result, error) {
	now := s.now()
	const capacity, refill = 30., 30. / 60.
	remaining, retry := s.runtimeWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return cursedapi.Result{}, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return cursedapi.Result{}, err
	}
	forbidden := s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
	if p.UserID <= 0 || p.Role != "admin" {
		return cursedapi.Result{}, forbidden
	}
	value, err := s.runtimePatchValue(r)
	if err != nil {
		return cursedapi.Result{}, err
	}
	row, revision, err := repo.PatchGlobalSetting(ctx, p, key, value, s.now())
	switch {
	case errors.Is(err, store.ErrForbidden):
		return cursedapi.Result{}, forbidden
	case errors.Is(err, store.ErrGlobalSettingNotFound):
		return cursedapi.Result{}, s.sessionError("215", "Setting not found", nil)
	case errors.Is(err, store.ErrGlobalSettingNotWritable):
		return cursedapi.Result{}, s.authFieldError("Setting is not writable on this backend", "value", object{"error": "this setting is read-only on this backend"})
	case errors.Is(err, store.ErrInvalidGlobalSettingValue):
		return cursedapi.Result{}, s.authFieldError("Invalid setting value", "value", object{"error": "does not match the setting type or constraints"})
	case err != nil:
		// Driver errors may contain both keys and submitted values.
		slog.Error("global settings database operation failed")
		return cursedapi.Result{}, s.sessionError("332", "Internal server error", nil)
	}
	meta := metadata(r, s.now())
	meta["revision"] = revision
	meta["restart_required"] = true
	return cursedapi.Result{Code: "EDITED", Data: object{"global_setting": row}, Metadata: meta}, nil
}

func (s *server) runtimePatchValue(r *http.Request) (json.RawMessage, error) {
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return nil, err
	}
	raw, present := data["global_setting"]
	if !present {
		return nil, s.authFieldError(invalidFields, "global_setting", missingObject())
	}
	item, ok := raw.(object)
	if !ok {
		return nil, s.authFieldError(invalidFields, "global_setting", typeError("object", raw))
	}
	value, present := item["value"]
	if !present {
		return nil, s.authFieldError(invalidFields, "value", object{"error": "is required", "required": true})
	}
	if len(item) != 1 {
		// Never echo input-controlled field names or values from a setting body.
		return nil, s.authFieldError(invalidFields, "global_setting", object{"error": "extra fields are not permitted"})
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, s.sessionError("063", "Invalid JSON body", nil)
	}
	return encoded, nil
}
