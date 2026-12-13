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

type nodeReadRepository interface {
	ReadNodeConfiguration(context.Context, store.Principal, string) (store.NodeConfiguration, int64, error)
	ListNodeConfigurations(context.Context, store.Principal, store.RuntimeQuery) ([]store.NodeConfiguration, int, error)
}

func (s *server) serveNodeRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(nodeReadRepository)
	if !ok || r.Method != http.MethodGet {
		return false
	}
	const base = "/v1/nodes"
	var id, subresource string
	if r.URL.Path != base {
		tail, matched := strings.CutPrefix(r.URL.Path, base+"/")
		if !matched {
			return false
		}
		var child bool
		id, subresource, child = strings.Cut(tail, "/")
		if id == "" || child && subresource != "node_settings" && subresource != "node_capabilities" {
			return false
		}
	}
	result, err := s.readNodes(r, repo, id, subresource)
	if err == nil && subresource != "" {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readNodes(r *http.Request, repo nodeReadRepository, id, subresource string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 60, 1
	remaining, retry := s.nodeReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	var query runtimeQuery
	if id == "" {
		q, err := parseRuntimeQuery(r.URL.Query(), []string{"node_id", "heartbeat_at", "version"}, []string{"node_id", "address", "version"})
		if err != nil {
			return result, s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
		}
		query = q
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
	result.Code = "SUCCESS"
	if id == "" {
		nodes, total, err := repo.ListNodeConfigurations(ctx, p, query.RuntimeQuery)
		if errors.Is(err, store.ErrForbidden) {
			return cursedapi.Result{}, forbidden
		}
		if err != nil {
			return cursedapi.Result{}, s.sessionFailure("list nodes")
		}
		if len(nodes) == 0 {
			result.Code = "EMPTY_RESULT"
			nodes = []store.NodeConfiguration{}
		}
		result.Data = cursedapi.Record{"nodes": nodes, "settings": query.Settings(total)}
		return result, nil
	}
	node, revision, err := repo.ReadNodeConfiguration(ctx, p, id)
	switch {
	case errors.Is(err, store.ErrForbidden):
		return cursedapi.Result{}, forbidden
	case errors.Is(err, store.ErrNodeNotFound):
		return cursedapi.Result{}, s.sessionError("215", "Node not found", nil)
	case err != nil:
		return cursedapi.Result{}, s.sessionFailure("read node")
	}
	switch subresource {
	case "node_settings":
		result.Data = cursedapi.Record{subresource: node.Settings}
	case "node_capabilities":
		result.Data = cursedapi.Record{subresource: node.Capabilities}
	default:
		result.Data = cursedapi.Record{"node": node}
	}
	if subresource != "" {
		result.Metadata = metadata(r, s.now())
		result.Metadata["revision"] = revision
	}
	return result, nil
}
