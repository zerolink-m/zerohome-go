package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type switchReadRepository interface {
	ListSwitches(context.Context, store.Principal, store.RuntimeQuery) ([]store.SwitchMetadata, int, error)
	GetSwitches(context.Context, store.Principal, []int64) ([]store.SwitchMetadata, error)
}

type switchItemRepository interface {
	ShareAccessRepository
	GetSwitches(context.Context, store.Principal, []int64) ([]store.SwitchMetadata, error)
	ReadSharedSwitch(context.Context, int64) (store.SwitchMetadata, error)
}

var switchColumns = []string{"id", "name", "enabled", "control_protocol", "state", "added_at", "updated_at"}

func (s *server) serveSwitchRead(w http.ResponseWriter, r *http.Request) bool {
	target, schema := discoveryTarget(r.URL.Path)
	if !schema && r.Method != http.MethodOptions && r.Method != http.MethodGet {
		return false
	}
	const collection = "/v1/switches"
	path, trailingSlash := strings.CutSuffix(target, "/")
	var rawIDs, rawID string
	if path != collection {
		if ids, bulk := strings.CutPrefix(path, collection+"/bulk/"); bulk {
			rawIDs = ids
			if rawIDs == "" || strings.ContainsRune(rawIDs, '/') {
				return false
			}
		} else {
			var ok bool
			rawID, ok = strings.CutPrefix(path, collection+"/")
			if !ok || rawID == "" || strings.ContainsRune(rawID, '/') {
				return false
			}
		}
	}
	repo, _ := s.sessions.(switchReadRepository)
	item, _ := s.sessions.(switchItemRepository)
	if rawID == "" && repo == nil || rawID != "" && item == nil {
		return false
	}
	if schema || r.Method == http.MethodOptions {
		if rawIDs != "" || rawID == "bulk" || trailingSlash || strings.Count(r.URL.EscapedPath(), "/") != strings.Count(r.URL.Path, "/") {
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
	if rawID != "" {
		w.Header().Set("Cache-Control", "private, no-store")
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
	var result cursedapi.Result
	var err error
	if rawID != "" {
		result, err = s.readSwitch(r, item, rawID)
	} else {
		result, err = s.readSwitches(r, repo, rawIDs)
	}
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readSwitch(r *http.Request, repo switchItemRepository, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 300, 5
	if remaining, retry := s.switchStateReadLimit.take(s.clientIP(r), now, capacity, refill); retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "switch_id", rawID)
	if len(paths) != 0 {
		return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}
	raw, query := recordingCredential(r)
	if raw == "" {
		return result, s.sessionError("177", "Токен отсутствует", itemField("headers", "Authorization", cursedapi.Record{"error": "token is required", "required": true, "type": "string"}))
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateRecordingSession(ctx, r.UserAgent(), raw, query, now)
	if err != nil {
		return result, err
	}
	var row store.SwitchMetadata
	if p.UserID > 0 {
		// Bulk and item session reads have identical visibility and child rules.
		rows, err := repo.GetSwitches(ctx, p, []int64{id})
		if err != nil {
			return result, s.switchReadError(err)
		}
		if len(rows) != 1 {
			return result, s.switchReadError(store.ErrSwitchNotFound)
		}
		row = rows[0]
	} else {
		scope := store.ShareScope{Type: "device_use", DeviceType: "switches", DeviceID: id}
		if _, err := s.authConfig.AuthorizeShareAccess(ctx, repo, raw, query, scope, now); err != nil {
			switch {
			case errors.Is(err, ErrShareTokenInvalid):
				return result, s.sessionError("167", "Токен невалиден или отозван", nil)
			case errors.Is(err, ErrShareTokenExpired):
				return result, s.sessionError("170", "Токен истёк", nil)
			case errors.Is(err, ErrShareScopeMismatch):
				return result, s.sessionError("167", "Токен доступа не подходит для этого ресурса", nil)
			case errors.Is(err, store.ErrShareNotFound), errors.Is(err, store.ErrShareInvalidScope):
				return result, s.sessionError("167", "Ссылка доступа отозвана или невалидна", nil)
			default:
				return result, s.sessionFailure("check switch share")
			}
		}
		row, err = repo.ReadSharedSwitch(ctx, id)
		if err != nil {
			return result, s.switchReadError(err)
		}
		row.Notify, row.ControlMetadata, row.LastUsed, row.LastUsedBy, row.Children = nil, nil, nil, nil, nil
	}
	if row.ID != id {
		return result, s.switchReadError(store.ErrSwitchNotFound)
	}
	return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"switch": row}}, nil
}

func (s *server) readSwitches(r *http.Request, repo switchReadRepository, rawIDs string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 60, 1
	remaining, retry := s.switchReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	queryErr := func(err *listquery.Error) error {
		return s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
	}
	var q runtimeQuery
	if rawIDs == "" {
		// Starlette treats semicolons as ordinary query value characters.
		params, _ := url.ParseQuery(strings.ReplaceAll(r.URL.RawQuery, ";", "%3B"))
		var parseErr *listquery.Error
		q, parseErr = parseRuntimeQuery(params, switchColumns, switchColumns)
		if parseErr != nil {
			return result, queryErr(parseErr)
		}
		if len(q.Search) > 0 {
			q.echo["search"] = listquery.SwitchSearchEcho(q.Search)
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	var rows []store.SwitchMetadata
	var total int
	if rawIDs != "" {
		// Both bulk read routes use the pinned parse_ids dependency and limit.
		ids, err := s.parseBulkSessionIDs(rawIDs)
		if err != nil {
			return result, err
		}
		rows, err = repo.GetSwitches(ctx, p, ids)
		if err == nil && len(rows) != len(ids) {
			err = store.ErrSwitchNotFound
		}
		if err != nil {
			return result, s.switchReadError(err)
		}
	} else {
		if parseErr := listquery.ResolveSwitchSearch(q.Search); parseErr != nil {
			return result, queryErr(parseErr)
		}
		rows, total, err = repo.ListSwitches(ctx, p, q.RuntimeQuery)
		if err != nil {
			return result, s.switchReadError(err)
		}
	}
	result.Code = "SUCCESS"
	if len(rows) == 0 {
		result.Code = "EMPTY_RESULT"
		rows = []store.SwitchMetadata{}
	}
	data := cursedapi.Record{"switches": rows}
	if rawIDs == "" {
		data["settings"] = q.Settings(total)
	}
	result.Data = data
	return result, nil
}

func (s *server) switchReadError(err error) error {
	switch {
	case errors.Is(err, store.ErrSwitchNotFound):
		return s.sessionError("215", "Устройство не найдено", nil)
	case errors.Is(err, store.ErrForbidden):
		return s.sessionError("167", "Токен невалиден или отозван", nil)
	default:
		// Database errors and stored metadata can contain secrets.
		slog.Error("switch metadata database operation failed")
		return s.sessionError("332", "Internal server error", nil)
	}
}
