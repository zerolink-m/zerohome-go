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

const nodeCapabilitiesResource = "node_capabilities"

type nodePatchRepository interface {
	PatchNodeCapabilities(context.Context, store.Principal, string, []store.NodeCapabilityPolicy, time.Time) (map[string]store.NodeCapability, int64, error)
}

func (s *server) serveNodePatch(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(nodePatchRepository)
	if !ok || r.Method != http.MethodPatch {
		return false
	}
	tail, ok := strings.CutPrefix(r.URL.Path, "/v1/nodes/")
	if !ok {
		return false
	}
	id, resource, _ := strings.Cut(tail, "/")
	if id == "" || resource != nodeCapabilitiesResource {
		return false
	}
	result, err := s.patchNodeCapabilities(r, repo, id)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) patchNodeCapabilities(r *http.Request, repo nodePatchRepository, id string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 30., 0.5
	remaining, retry := s.nodeWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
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
	result.Code = "EDITED"
	result.Data = cursedapi.Record{nodeCapabilitiesResource: capabilities}
	result.Metadata = metadata(r, s.now())
	result.Metadata["revision"] = revision
	result.Metadata["restart_required"] = true
	return result, nil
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
