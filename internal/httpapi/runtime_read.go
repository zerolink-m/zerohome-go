package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type runtimeReadRepository interface {
	GetGlobalSetting(context.Context, store.Principal, string) (store.GlobalSetting, int64, error)
	ListGlobalSettings(context.Context, store.Principal, store.RuntimeQuery) ([]store.GlobalSetting, int, int64, error)
}

func (s *server) serveRuntimeRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(runtimeReadRepository)
	if !ok || r.Method == http.MethodOptions {
		return false
	}
	const path = "/v1/global_settings"
	key := ""
	if r.URL.Path != path {
		key, ok = strings.CutPrefix(r.URL.Path, path+"/")
		if !ok || key == "" || strings.ContainsRune(key, '/') {
			return false
		}
	}
	if r.Method != http.MethodGet {
		allow := http.MethodGet
		if _, writable := s.sessions.(runtimePatchRepository); writable && key != "" {
			allow = "GET, PATCH"
		}
		w.Header().Set("Allow", allow)
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	result, err := s.readRuntime(r, repo, key)
	if err != nil {
		s.writeSessionItems(w, r, cursedapi.Result{}, err)
		return true
	}
	body, err := json.Marshal(cursedapi.Record{
		"code": s.api.Profile.Code(result.Code).Number, "code_detail": s.api.Profile.Code(result.Code).Detail,
		"metadata": result.Metadata, "error": cursedapi.Record{}, "data": result.Data,
	})
	if err != nil {
		s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
		return true
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(s.api.Profile.Code(result.Code).HTTPStatus)
	_, _ = w.Write(body)
	return true
}

func (s *server) readRuntime(r *http.Request, repo runtimeReadRepository, key string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 60, 1
	remaining, retry := s.runtimeReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	var q runtimeQuery
	if key == "" {
		var parseErr *listquery.Error
		q, parseErr = parseRuntimeQuery(r.URL.Query(), []string{"key"}, []string{"key"})
		if parseErr != nil {
			return result, s.sessionError(parseErr.Code, parseErr.Message, cursedapi.Record{"query": parseErr.Query})
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	forbidden := s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
	if p.UserID <= 0 || p.Role != "admin" {
		return result, forbidden
	}
	var revision int64
	result.Code = "SUCCESS"
	if key == "" {
		var rows []store.GlobalSetting
		var total int
		rows, total, revision, err = repo.ListGlobalSettings(ctx, p, q.RuntimeQuery)
		if len(rows) == 0 {
			result.Code = "EMPTY_RESULT"
			rows = []store.GlobalSetting{}
		}
		result.Data = cursedapi.Record{"global_settings": rows, "settings": q.Settings(total)}
	} else {
		var row store.GlobalSetting
		row, revision, err = repo.GetGlobalSetting(ctx, p, key)
		result.Data = cursedapi.Record{"global_setting": row}
	}
	switch {
	case errors.Is(err, store.ErrForbidden):
		return cursedapi.Result{}, forbidden
	case errors.Is(err, store.ErrGlobalSettingNotFound):
		return cursedapi.Result{}, s.sessionError("215", "Setting not found", nil)
	case err != nil:
		// Never attach DB errors, setting keys, or stored values to logs or errors.
		slog.Error("global settings database operation failed")
		return cursedapi.Result{}, s.sessionError("332", "Internal server error", nil)
	}
	result.Metadata = metadata(r, s.now())
	result.Metadata["revision"] = revision
	return result, nil
}

type runtimeQuery struct {
	store.RuntimeQuery
	echo map[string]any
}

func (q runtimeQuery) Settings(total int) map[string]any {
	return map[string]any{
		"total": total, "limit": q.Limit, "offset": q.Offset, "order": q.echo["order"],
		"sort_by": q.echo["sort_by"], "search": q.echo["search"], "search_column": q.echo["search_column"],
		"search_method": q.echo["search_method"], "filter": nil,
	}
}

func runtimeQueryError(code, message, key, reason string, meta map[string]any) *listquery.Error {
	if meta == nil {
		meta = make(map[string]any)
	}
	meta["error"] = reason
	status := http.StatusBadRequest
	if code == "297" || code == "300" {
		status = http.StatusUnprocessableEntity
	} else if code == "351" {
		status = http.StatusNotImplemented
	}
	return &listquery.Error{Code: code, Status: status, Message: message, Query: map[string]any{key: meta}}
}

func parseRuntimeQuery(params url.Values, sortable, searchable []string) (runtimeQuery, *listquery.Error) {
	if params.Has("filter") {
		return runtimeQuery{}, runtimeQueryError("153", "Advanced filter is not supported by this endpoint", "filter", "function is not supported", nil)
	}
	// The Python runtime and session dependencies share numeric paging rules.
	page, err := listquery.ParseSessions(url.Values{"limit": params["limit"], "offset": params["offset"]})
	if err != nil {
		return runtimeQuery{}, err
	}
	q := runtimeQuery{RuntimeQuery: store.RuntimeQuery{Limit: page.Limit, Offset: page.Offset}, echo: make(map[string]any)}
	get := func(key string) (string, bool) {
		values := params[key]
		if len(values) == 0 {
			return "", false
		}
		return values[len(values)-1], true
	}
	var fields []string
	if raw, ok := get("sort_by"); ok {
		fields, err = splitRuntimeList(raw, "sort_by")
		if err != nil {
			return runtimeQuery{}, err
		}
		for _, field := range fields {
			if !slices.Contains(sortable, field) {
				return runtimeQuery{}, runtimeQueryError("125", "Invalid sort field", "sort_by", "field is not sortable", map[string]any{"enum": sortedRuntimeColumns(sortable), "value": field})
			}
		}
		q.echo["sort_by"] = strings.Join(fields, ",")
	}
	directions := []string{"asc"}
	if raw, ok := get("order"); ok {
		directions, err = splitRuntimeList(raw, "order")
		if err != nil {
			return runtimeQuery{}, err
		}
		for i, token := range directions {
			directions[i] = strings.ToLower(token)
			if directions[i] != "asc" && directions[i] != "desc" {
				return runtimeQuery{}, runtimeQueryError("066", "Invalid query parameters", "order", "invalid direction", map[string]any{"enum": []string{"asc", "desc"}, "value": token})
			}
		}
		if len(directions) == 1 && len(fields) > 0 {
			directions = slices.Repeat(directions, len(fields))
		}
		if len(directions) > 1 && len(directions) != len(fields) {
			return runtimeQuery{}, runtimeQueryError("066", "Invalid query parameters", "order", "must have one value or one per sort_by column", map[string]any{"actual_length": len(directions), "value": raw})
		}
	}
	for i, field := range fields {
		q.Sort = append(q.Sort, filtering.SortTerm{Field: field, Desc: directions[i%len(directions)] == "desc"})
	}
	q.echo["order"] = strings.Join(directions, ",")
	search, hasSearch := get("search")
	column, hasColumn := get("search_column")
	method, hasMethod := get("search_method")
	if hasSearch || hasColumn || hasMethod {
		if err := q.parseSearch(search, column, method, hasSearch, hasColumn, hasMethod, searchable); err != nil {
			return runtimeQuery{}, err
		}
	}
	if params.Has("expand") {
		return runtimeQuery{}, runtimeQueryError("351", "Expansion is not implemented on this endpoint", "expand", "function is not implemented", nil)
	}
	return q, nil
}

func (q *runtimeQuery) parseSearch(search, column, method string, hasSearch, hasColumn, hasMethod bool, searchable []string) *listquery.Error {
	if !hasSearch || !hasColumn {
		field := "search_column"
		if !hasSearch {
			field = "search"
		}
		return runtimeQueryError("066", "search and search_column must be passed together", field, "is required with the other", map[string]any{"required": true})
	}
	values, err := splitRuntimeList(search, "search")
	if err != nil {
		return err
	}
	columns, err := splitRuntimeList(column, "search_column")
	if err != nil {
		return err
	}
	methods := []string{"include"}
	if hasMethod {
		methods, err = splitRuntimeList(method, "search_method")
		if err != nil {
			return err
		}
	}
	allowed := []string{"equals", "exactly", "include", "starts", "ends", "exclude"}
	for _, value := range methods {
		if !slices.Contains(allowed, value) {
			return runtimeQueryError("066", "Invalid search method", "search_method", "unknown method", map[string]any{"enum": allowed, "value": value})
		}
	}
	for _, value := range columns {
		if !slices.Contains(searchable, value) {
			return runtimeQueryError("127", "Invalid search column", "search_column", "column is not searchable", map[string]any{"enum": sortedRuntimeColumns(searchable), "value": value})
		}
	}
	n := len(values)
	if len(columns) == 1 {
		columns = slices.Repeat(columns, n)
	}
	if len(methods) == 1 {
		methods = slices.Repeat(methods, n)
	}
	if len(columns) != n || len(methods) != n {
		return &listquery.Error{Code: "300", Status: http.StatusUnprocessableEntity, Message: "Search values, columns and methods have different lengths", Query: map[string]any{
			"search":        map[string]any{"error": fmt.Sprintf("%d values", n), "actual_length": n},
			"search_column": map[string]any{"error": fmt.Sprintf("%d columns", len(columns)), "actual_length": len(columns)},
			"search_method": map[string]any{"error": fmt.Sprintf("%d comparisons", len(methods)), "actual_length": len(methods)},
		}}
	}
	for i, value := range values {
		q.Search = append(q.Search, listquery.SearchTerm{Field: columns[i], Method: methods[i], Value: value})
		if strings.ContainsAny(value, `,'"`) {
			values[i] = "'" + strings.ReplaceAll(value, "'", "''") + "'"
		}
	}
	q.echo["search"], q.echo["search_column"], q.echo["search_method"] = strings.Join(values, ","), strings.Join(columns, ","), strings.Join(methods, ",")
	return nil
}

func sortedRuntimeColumns(columns []string) []string {
	out := slices.Clone(columns)
	slices.Sort(out)
	return out
}

func splitRuntimeList(raw, field string) ([]string, *listquery.Error) {
	var out []string
	invalid := func(message string) *listquery.Error {
		return runtimeQueryError("066", "Invalid query parameters", field, message, map[string]any{"value": raw})
	}
	for rest := raw; ; rest = rest[1:] {
		var value string
		if len(rest) > 0 && (rest[0] == '\'' || rest[0] == '"') {
			quote := rest[0]
			rest = rest[1:]
			var b strings.Builder
			for {
				end := strings.IndexByte(rest, quote)
				if end < 0 {
					return nil, invalid("unterminated quote")
				}
				b.WriteString(rest[:end])
				rest = rest[end+1:]
				if len(rest) == 0 || rest[0] != quote {
					break
				}
				b.WriteByte(quote)
				rest = rest[1:]
			}
			if len(rest) != 0 && rest[0] != ',' {
				return nil, invalid("unexpected characters after closing quote")
			}
			value = b.String()
		} else {
			end := strings.IndexByte(rest, ',')
			if end < 0 {
				end = len(rest)
			}
			value, rest = rest[:end], rest[end:]
			if strings.ContainsAny(value, `'"`) {
				return nil, invalid("quotes are only allowed around a whole value")
			}
		}
		if value == "" {
			return nil, runtimeQueryError("297", "A multi search list contains an empty position", field, "empty position in list", map[string]any{"value": raw})
		}
		out = append(out, value)
		if rest == "" {
			return out, nil
		}
	}
}
