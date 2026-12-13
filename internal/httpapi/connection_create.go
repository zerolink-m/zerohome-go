package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type connectionCreateRepository interface {
	CreateDisabledConnection(context.Context, store.Principal, store.DisabledConnection, time.Time) (store.ConnectionMetadata, error)
}

func (s *server) serveConnectionCreate(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(connectionCreateRepository)
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	if !ok || r.Method != http.MethodPost || path != "/v1/connections" {
		return false
	}
	return s.serveConnectionWrite(w, r, &s.connectionWriteLimit, path, trailingSlash, func(now time.Time) (cursedapi.Result, error) {
		return s.createConnection(r, repo, now)
	})
}

func (s *server) createConnection(r *http.Request, repo connectionCreateRepository, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	raw, present := data["connection"]
	if !present {
		return result, s.authFieldError(invalidFields, "connection", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return result, s.authFieldError(invalidFields, "connection", typeError("object", raw))
	}
	input, fields := validateConnectionCreate(props)
	if len(fields) != 0 {
		return result, s.sessionError("269", invalidFields, object{"fields": fields})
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
	// Omitted enabled defaults to 1 in the original API, never silently downgrade it.
	if !cameraFlagOff(props["enabled"]) {
		return result, s.sessionError("353", "Provider activation and synchronization are not supported", nil)
	}
	row, err := repo.CreateDisabledConnection(ctx, p, input, now)
	switch {
	case errors.Is(err, store.ErrConnectionKeyUnavailable):
		return result, s.sessionError("373", "Secure credential storage is unavailable", nil)
	case errors.Is(err, store.ErrForbidden):
		return result, s.connectionReadError(err)
	case err != nil:
		return result, s.sessionFailure("create disabled connection")
	}
	if !input.Matches(p, row) {
		return result, s.sessionFailure("invalid disabled connection projection")
	}
	return cursedapi.Result{Code: "CREATED", Data: object{"connection": row.ForPrincipal(p)}}, nil
}

func validateConnectionCreate(props object) (store.DisabledConnection, object) {
	fields := object{}
	for key := range props {
		switch key {
		case "provider", "name", "meta", "enabled":
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	provider, _ := props["provider"].(string)
	if provider != "tuya_cloud" && provider != "ufanet-smart-home" {
		fields["provider"] = userPatchEnum("'tuya_cloud' or 'ufanet-smart-home'")
	}
	name, field := userPatchString(props["name"], store.MaxConnectionNameLength)
	if field != nil {
		fields["name"] = field
	}
	meta, ok := props["meta"].(object)
	if !ok {
		fields["meta"] = typeError("object", props["meta"])
	}
	if value, present := props["enabled"]; present {
		if flag, _ := userPatchFlag(value); flag == nil || *flag == 0 && !cameraFlagOff(value) {
			fields["enabled"] = userPatchEnum("0 or 1")
		}
	}
	for _, key := range []string{"provider", "name", "meta"} {
		if _, present := props[key]; !present {
			fields[key] = object{"error": "is required", "required": true}
		}
	}
	if len(fields) != 0 {
		return store.DisabledConnection{}, fields
	}
	input, err := store.NewDisabledConnection(provider, *name, meta)
	if err != nil {
		fields["meta"] = object{"error": "invalid provider metadata"}
	}
	return input, fields
}
