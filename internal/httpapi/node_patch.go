package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	nodeCapabilitiesResource = "node_capabilities"
	nodeSettingsResource     = "node_settings"
)

type nodePatchRepository interface {
	PatchNodeCapabilities(context.Context, store.Principal, string, []store.NodeCapabilityPolicy, time.Time) (map[string]store.NodeCapability, int64, error)
}

type nodeSettingsPatchRepository interface {
	PatchNodeSettings(context.Context, store.Principal, string, map[string]any, time.Time) (map[string]json.RawMessage, int64, error)
}

func (s *server) serveNodePatch(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPatch {
		return false
	}
	tail, ok := strings.CutPrefix(r.URL.Path, "/v1/nodes/")
	if !ok {
		return false
	}
	id, resource, _ := strings.Cut(tail, "/")
	if id == "" {
		return false
	}
	var result cursedapi.Result
	var err error
	switch resource {
	case nodeSettingsResource:
		repo, ok := s.sessions.(nodeSettingsPatchRepository)
		if !ok {
			return false
		}
		result, err = s.patchNodeSettings(r, repo, id)
		if err == nil {
			w.Header().Set("Cache-Control", "private, no-store")
		}
	case nodeCapabilitiesResource:
		repo, ok := s.sessions.(nodePatchRepository)
		if !ok {
			return false
		}
		result, err = s.patchNodeCapabilities(r, repo, id)
	default:
		return false
	}
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) limitNodeWrite(r *http.Request, now time.Time) error {
	const capacity, refill = 30., 0.5
	remaining, retry := s.nodeWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	return nil
}

func (s *server) patchNodeSettings(r *http.Request, repo nodeSettingsPatchRepository, id string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitNodeWrite(r, now); err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	forbidden := s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
	if p.Role != "admin" || p.UserID <= 0 {
		return result, forbidden
	}
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	value, present := data[nodeSettingsResource]
	if !present {
		return result, s.authFieldError(invalidFields, nodeSettingsResource, missingObject())
	}
	patch, ok := value.(object)
	if !ok {
		return result, s.authFieldError(invalidFields, nodeSettingsResource, typeError("object", value))
	}
	settings, revision, err := repo.PatchNodeSettings(ctx, p, id, patch, now)
	switch {
	case errors.Is(err, store.ErrForbidden):
		return result, forbidden
	case errors.Is(err, store.ErrNodeNotFound):
		return result, s.sessionError("215", "Node not found", nil)
	case errors.Is(err, store.ErrUnknownNodeSetting):
		return result, s.sessionError("295", "Unknown or non-node setting", itemField("fields", "settings", cursedapi.Record{
			"error": "contains unknown or non-node keys",
		}))
	case errors.Is(err, store.ErrNodeSettingNotWritable):
		return result, s.authFieldError("Setting is not writable on this backend", "settings", object{
			"error": "contains settings that are read-only on this backend",
		})
	case errors.Is(err, store.ErrInvalidNodeConfiguration):
		return result, s.sessionError("269", "Invalid node configuration", nil)
	case err != nil:
		return result, s.sessionFailure("patch node settings")
	}
	return s.nodeEditedResult(r, nodeSettingsResource, settings, revision), nil
}

func (s *server) patchNodeCapabilities(r *http.Request, repo nodePatchRepository, id string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitNodeWrite(r, now); err != nil {
		return result, err
	}
	policies, err := s.readNodeCapabilityPolicies(r)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	forbidden := s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
	if p.Role != "admin" || p.UserID <= 0 {
		return result, forbidden
	}

	capabilities, revision, err := repo.PatchNodeCapabilities(ctx, p, id, policies, now)
	var unknown *store.UnknownNodeCapabilitiesError
	var invalid *store.InvalidNodeCapabilityPolicyError
	switch {
	case errors.Is(err, store.ErrForbidden):
		return result, forbidden
	case errors.Is(err, store.ErrNodeNotFound):
		return result, s.sessionError("215", "Node not found", nil)
	case errors.Is(err, store.ErrInvalidNodeConfiguration):
		return result, s.sessionError("269", "Invalid node configuration", nil)
	case errors.As(err, &unknown):
		return result, s.sessionError("295", "Unknown node capability", itemField("fields", "capabilities", cursedapi.Record{
			"error": "contains unknown capabilities", "value": unknown.Names,
		}))
	case errors.As(err, &invalid):
		return result, s.sessionError("269", invalid.Error(), nil)
	case err != nil:
		return result, s.sessionFailure("patch node capabilities")
	}
	return s.nodeEditedResult(r, nodeCapabilitiesResource, capabilities, revision), nil
}

func (s *server) nodeEditedResult(r *http.Request, resource string, value any, revision int64) cursedapi.Result {
	meta := metadata(r, s.now())
	meta["revision"] = revision
	meta["restart_required"] = true
	return cursedapi.Result{Code: "EDITED", Data: cursedapi.Record{resource: value}, Metadata: meta}
}

func (s *server) readNodeCapabilityPolicies(r *http.Request) ([]store.NodeCapabilityPolicy, error) {
	var raw bytes.Buffer
	if r.Body != nil {
		copy := r.Clone(r.Context())
		copy.Body = io.NopCloser(io.TeeReader(r.Body, &raw))
		r = copy
	}
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return nil, err
	}
	value, present := data[nodeCapabilitiesResource]
	if !present {
		return nil, s.authFieldError(invalidFields, nodeCapabilitiesResource, missingObject())
	}
	policies, ok := value.(object)
	if !ok {
		return nil, s.authFieldError(invalidFields, nodeCapabilitiesResource, typeError("object", value))
	}
	fields := object{}
	for name, policy := range policies {
		if _, ok := policy.(object); !ok {
			field := typeError("object", policy)
			switch strings.ToLower(name) {
			case "password", "old_password", "new_password", "token", "secret", "api_key", "key", "authorization":
			default:
				addAuthSafeValue(field, policy)
			}
			fields[name] = field
		}
	}
	if len(fields) != 0 {
		return nil, s.sessionError("269", invalidFields, cursedapi.Record{"fields": fields})
	}
	out := make([]store.NodeCapabilityPolicy, 0, len(policies))
	if len(policies) <= 1 {
		for name, policy := range policies {
			out = append(out, store.NodeCapabilityPolicy{Name: name, Values: policy.(object)})
		}
		return out, nil
	}
	// Preserve JSON member order for Python's first failing policy, including
	// duplicate names (first position, last value). The envelope was validated above.
	var envelope map[string]json.RawMessage
	var payload map[string]json.RawMessage
	if json.Unmarshal(raw.Bytes(), &envelope) != nil || json.Unmarshal(envelope["data"], &payload) != nil {
		return nil, s.sessionError("063", "Invalid JSON body", nil)
	}
	decoder := json.NewDecoder(bytes.NewReader(payload[nodeCapabilitiesResource]))
	_, _ = decoder.Token() // opening object
	seen := make(map[string]bool, len(policies))
	for decoder.More() {
		token, err := decoder.Token()
		name, ok := token.(string)
		if err != nil || !ok || decoder.Decode(new(json.RawMessage)) != nil {
			return nil, s.sessionError("063", "Invalid JSON body", nil)
		}
		if !seen[name] {
			out = append(out, store.NodeCapabilityPolicy{Name: name, Values: policies[name].(object)})
			seen[name] = true
		}
	}
	return out, nil
}
