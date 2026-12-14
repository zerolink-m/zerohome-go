package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type connectionReadRepository interface {
	ListConnections(context.Context, store.Principal, store.RuntimeQuery, *store.ConnectionFilter) ([]store.ConnectionMetadata, int, error)
	GetConnections(context.Context, store.Principal, []int64) ([]store.ConnectionMetadata, error)
}

var connectionListColumns = []string{"id", "provider", "name", "enabled", "added_at", "updated_at"}

func (s *server) serveConnectionRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(connectionReadRepository)
	if !ok {
		return false
	}
	target, schema := discoveryTarget(r.URL.Path)
	if !schema && r.Method != http.MethodOptions && r.Method != http.MethodGet {
		return false
	}
	const base = "/v1/connections"
	path, trailingSlash := strings.CutSuffix(target, "/")
	var raw string
	var bulk bool
	if path != base {
		raw, ok = strings.CutPrefix(path, base+"/")
		if !ok {
			return false
		}
		raw, bulk = strings.CutPrefix(raw, "bulk/")
		if raw == "" || strings.ContainsRune(raw, '/') {
			return false
		}
	}
	if schema || r.Method == http.MethodOptions {
		if bulk || raw == "bulk" || trailingSlash || strings.Count(r.URL.EscapedPath(), "/") != strings.Count(r.URL.Path, "/") {
			return false
		}
		w.Header().Set("Cache-Control", "private, no-store")
		if schema {
			s.serveEndpointSchema(w, r)
		} else {
			s.api.ServeHTTP(w, r)
		}
		return true
	}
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
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.readConnections(r, repo, raw, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readConnections(r *http.Request, repo connectionReadRepository, raw string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	var p store.Principal
	var err error
	// Generated list routes resolve supplied credentials before the rate hook;
	// manual item/bulk routes and anonymous list requests charge first.
	authFirst := raw == "" && len(r.Header.Values("Authorization")) != 0
	if authFirst {
		p, err = s.authenticateSession(ctx, r, now)
		if err != nil {
			return result, err
		}
	}
	const capacity, refill = 60, 1
	remaining, retry := s.connectionReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	if !authFirst {
		p, err = s.authenticateSession(ctx, r, now)
		if err != nil {
			return result, err
		}
	}
	if p.UserID <= 0 {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	if raw == "" {
		return s.listConnections(ctx, r, repo, p)
	}
	var ids []int64
	if bulk {
		ids, err = s.parseConnectionBulkIDs(raw)
		if err != nil {
			return result, err
		}
	} else {
		paths := cursedapi.Record{}
		id := parseItemPathInt(paths, "connection_id", raw)
		if len(paths) != 0 {
			return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
		}
		ids = []int64{id}
	}
	rows, err := repo.GetConnections(ctx, p, ids)
	if err != nil {
		return result, s.connectionReadError(err)
	}
	if len(rows) != len(ids) {
		return result, s.connectionReadError(store.ErrConnectionNotFound)
	}
	for i, row := range rows {
		if row.ID != ids[i] {
			return result, s.connectionReadError(store.ErrConnectionNotFound)
		}
	}
	result.Code = "SUCCESS"
	if !bulk {
		result.Data = cursedapi.Record{"connection": rows[0].ForPrincipal(p)}
	} else {
		result.Data = cursedapi.Record{"connections": restrictConnections(rows, p)}
	}
	return result, nil
}

func (s *server) listConnections(ctx context.Context, r *http.Request, repo connectionReadRepository, p store.Principal) (cursedapi.Result, error) {
	var result cursedapi.Result
	params, _ := url.ParseQuery(strings.ReplaceAll(r.URL.RawQuery, ";", "%3B"))
	filterValues := params["filter"]
	params.Del("filter")
	q, parseErr := parseRuntimeQuery(params, connectionListColumns, connectionListColumns)
	if parseErr != nil {
		return result, s.sessionError(parseErr.Code, parseErr.Message, cursedapi.Record{"query": parseErr.Query})
	}
	// The generated route zips sort_by with order. Its implicit order is
	// a single "asc", so subsequent columns apply only with explicit order.
	if !params.Has("order") && len(q.Sort) > 1 {
		q.Sort = q.Sort[:1]
	}
	var filter *store.ConnectionFilter
	if len(filterValues) > 1 {
		return result, s.sessionError("066", "Invalid query parameters", itemField("query", "filter", cursedapi.Record{"error": "supply this parameter only once"}))
	}
	if len(filterValues) == 1 {
		var err error
		filter, err = store.ParseConnectionFilter(filterValues)
		if err != nil {
			var bad *filtering.Error
			if errors.As(err, &bad) {
				return result, s.connectionQueryError(bad.Field, bad.Detail)
			}
			return result, s.sessionFailure("parse connection filter")
		}
	}
	if partial := params["partial_allowed"]; len(partial) != 0 {
		if len(partial) != 1 || (partial[0] != "true" && partial[0] != "false") {
			return result, s.sessionError("066", "partial_allowed must be true or false.", nil)
		}
		if partial[0] == "true" {
			return result, s.sessionError("153", "Partial execution requires a bulk route.", nil)
		}
	}
	// The integer columns of connections are a subset of those of switches.
	if listquery.ResolveSwitchSearch(q.Search) != nil {
		return result, s.connectionQueryError("search", "Value is incompatible with the search field type")
	}
	if len(q.Search) > 0 {
		q.echo["search"] = listquery.SwitchSearchEcho(q.Search)
	}
	rows, total, err := repo.ListConnections(ctx, p, q.RuntimeQuery, filter)
	if err != nil {
		return result, s.sessionFailure("list connection metadata")
	}
	result.Code = "SUCCESS"
	if len(rows) == 0 {
		result.Code = "EMPTY_RESULT"
	}
	settings := q.Settings(total)
	if filter != nil {
		settings["filter"] = filter.Echo()
	}
	result.Data = cursedapi.Record{"connections": restrictConnections(rows, p), "settings": settings}
	return result, nil
}

func restrictConnections(rows []store.ConnectionMetadata, p store.Principal) []store.ConnectionMetadata {
	out := make([]store.ConnectionMetadata, len(rows))
	for i, row := range rows {
		out[i] = row.ForPrincipal(p)
	}
	return out
}

func (s *server) connectionQueryError(field, reason string) error {
	return s.sessionError("066", s.api.Profile.ByNumber("066").Detail, itemField("query", field, cursedapi.Record{"error": reason}))
}

func (s *server) connectionReadError(err error) error {
	switch {
	case errors.Is(err, store.ErrConnectionNotFound):
		return s.sessionError("215", "Соединение не найдено", nil)
	case errors.Is(err, store.ErrForbidden):
		return s.sessionError("167", "Токен невалиден или отозван", nil)
	default:
		return s.sessionFailure("read connection metadata")
	}
}

func (s *server) parseConnectionBulkIDs(raw string) ([]int64, error) {
	seen := make(map[int64]bool)
	ids := make([]int64, 0)
	for token := range strings.SplitSeq(raw, ",") {
		token = strings.TrimFunc(token, func(r rune) bool {
			return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f
		})
		id, err := strconv.ParseInt(token, 10, 64)
		if err != nil || strings.IndexFunc(token, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
			return nil, s.sessionError("269", "Some path parameters are invalid", itemField("path", "ids", cursedapi.Record{
				"error": "must be a comma-separated list of integers", "type": "string", "value": raw,
			}))
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) > store.MaxConnectionBulk {
		return nil, s.sessionError("132", fmt.Sprintf("At most %d ids per bulk request", store.MaxConnectionBulk), itemField("path", "ids", cursedapi.Record{
			"error": "too many ids", "max_length": store.MaxConnectionBulk, "actual_length": len(ids),
		}))
	}
	return ids, nil
}
