package httpapi

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const sessionListPath = "/v1/users/{user_id}/sessions"

//go:embed schema/sessions.json
var sessionsSchema json.RawMessage

// SessionRepository is the subset of the existing database used by session listing.
type SessionRepository interface {
	AuthenticateRequest(context.Context, string, string, time.Time) (store.Principal, error)
	ListParsedSessions(context.Context, store.Principal, int64, listquery.Query, time.Time) ([]store.Session, int64, error)
}

func (s *server) serveSessions(w http.ResponseWriter, r *http.Request) bool {
	if s.sessions == nil {
		return false
	}
	const prefix, suffix = "/v1/users/", "/sessions"
	path, schema := strings.CutPrefix(r.URL.EscapedPath(), serviceSchemaPrefix)
	rest, ok := strings.CutPrefix(path, prefix)
	id, match := strings.CutSuffix(rest, suffix)
	if !ok || !match || id == "" || strings.ContainsRune(id, '/') {
		return false
	}
	decoded, err := url.PathUnescape(id)
	if err != nil || strings.ContainsRune(decoded, '/') {
		return false
	}
	if r.Method == http.MethodGet || r.Method == http.MethodOptions && !schema {
		s.api.ServeHTTP(w, r)
	} else {
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
	}
	return true
}

func (s *server) extractBearer(r *http.Request) (string, error) {
	auth := r.Header.Get("Authorization")
	token := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	switch {
	case auth == "", strings.HasPrefix(auth, "Bearer ") && token == "":
		return "", s.sessionError("177", "Токен отсутствует", cursedapi.Record{
			"headers": cursedapi.Record{"Authorization": cursedapi.Record{"error": "token is required", "required": true, "type": "string"}},
		})
	case !strings.HasPrefix(auth, "Bearer "):
		return "", s.sessionError("167", "Неподдерживаемая схема авторизации (ожидается Bearer)", nil)
	}
	return token, nil
}

func (s *server) authenticateSession(ctx context.Context, r *http.Request, now time.Time) (store.Principal, error) {
	token, err := s.extractBearer(r)
	if err != nil {
		return store.Principal{}, err
	}
	return s.authenticateBearer(ctx, r, token, now)
}

func (s *server) authenticateBearer(ctx context.Context, r *http.Request, token string, now time.Time) (store.Principal, error) {
	p, err := s.sessions.AuthenticateRequest(ctx, token, r.UserAgent(), now)
	switch {
	case err == nil:
		return p, nil
	case errors.Is(err, store.ErrTokenInvalid):
		return store.Principal{}, s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.Is(err, store.ErrUserAgentMismatch):
		return store.Principal{}, s.sessionError("167", "User-Agent не совпадает с сессией — сессия удалена", nil)
	case errors.Is(err, store.ErrTokenExpired):
		return store.Principal{}, s.sessionError("170", "Сессия истекла", nil)
	default:
		return store.Principal{}, s.sessionFailure("authenticate")
	}
}

func (s *server) listSessions(c *cursedapi.Context) (any, error) {
	r := c.Request
	now := s.now()
	// Bound database work even if MySQL is stalled while a client stays connected.
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return nil, err
	}
	const readCapacity, readRefill = 60, 1
	remaining, retry := s.sessionReadLimit.take(s.clientIP(r), now, readCapacity, readRefill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, readCapacity, readRefill)
		return nil, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	q, parseErr := listquery.ParseSessions(r.URL.Query())
	if parseErr != nil {
		var details cursedapi.Record
		if len(parseErr.Query) > 0 {
			details = cursedapi.Record{"query": parseErr.Query}
		}
		return nil, s.sessionError(parseErr.Code, parseErr.Message, details)
	}
	rawID := c.Param("user_id")
	uid, err := strconv.ParseInt(strings.TrimSpace(rawID), 10, 64)
	if err != nil {
		return nil, s.sessionError("269", "Some path parameters are invalid", sessionPathError("must be an integer", rawID))
	}
	rows, total, err := s.sessions.ListParsedSessions(ctx, p, uid, q, now)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrForbidden):
			return nil, s.sessionError("189", "Доступ к чужим сессиям запрещён", nil)
		case errors.Is(err, store.ErrUserNotFound):
			return nil, s.sessionError("215", "Пользователь не найден", sessionPathError("object not found", uid))
		default:
			return nil, s.sessionFailure("list")
		}
	}
	if rows == nil {
		rows = []store.Session{}
	}
	code := "SUCCESS"
	if len(rows) == 0 {
		code = "EMPTY_RESULT"
	}
	return cursedapi.Result{Code: code, Data: cursedapi.Record{"sessions": rows, "settings": q.Settings(int(total))}}, nil
}

func (s *server) sessionDiscovery(c *cursedapi.Context) (any, error) {
	r := c.Request
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	var p store.Principal
	if r.Method != http.MethodOptions || len(r.Header.Values("Authorization")) != 0 {
		var err error
		p, err = s.authenticateSession(ctx, r, s.now())
		if err != nil {
			return nil, err
		}
	}
	uid, parseErr := strconv.ParseInt(strings.TrimSpace(c.Param("user_id")), 10, 64)
	visible := parseErr == nil && p.UserID > 0 && (p.UserID == uid || p.Role == "admin")
	h := http.Header{"Cache-Control": {"private, no-store"}}
	if r.Method == http.MethodGet {
		if !visible {
			return nil, s.sessionError("215", "Endpoint schema not found", nil)
		}
		return cursedapi.Result{Headers: h, Data: sessionsSchema}, nil
	}

	methods, functions := []string{http.MethodOptions}, []string{}
	h.Set("Cursed-Auth", "bearer")
	h.Set("Cursed-Paging-Max-Limit", "255")
	h.Set("Cursed-Supported-Functions", "none")
	for _, key := range []string{"Bulk", "Cache", "Max-Bulk", "Paging", "Search", "Streaming"} {
		h.Set("Cursed-"+key, "off")
	}
	if visible {
		methods = []string{http.MethodGet, http.MethodOptions}
		functions = []string{"GET.limit", "GET.offset", "GET.sort_by", "GET.order", "GET.search", "GET.search_method", "GET.search_column", "GET.filter", "GET.multi_search", "GET.pagination"}
		h.Set("Cursed-Paging", "on")
		h.Set("Cursed-Search", "on")
		h.Set("Cursed-Supported-Functions", strings.Join(functions, ","))
		h.Set("Cursed-Schema-Url", schemaURL(r))
	}
	h.Set("Allow", strings.Join(methods, ", "))
	return cursedapi.Result{Headers: h, Data: cursedapi.Record{"endpoint": cursedapi.Record{
		"path": r.URL.Path, "methods": methods, "supported_functions": functions,
	}}}, nil
}

func sessionPathError(message string, value any) cursedapi.Record {
	return cursedapi.Record{"path": cursedapi.Record{"user_id": cursedapi.Record{
		"error": message, "type": "int", "value": value,
	}}}
}

func (s *server) sessionError(number, detail string, data cursedapi.Record) error {
	return &cursedapi.Error{Name: s.api.Profile.ByNumber(number).Name, Detail: detail, Data: data}
}

func (s *server) sessionFailure(operation string) error {
	// Do not log request credentials or driver errors that might contain data.
	slog.Error("session database operation failed", "operation", operation)
	return s.sessionError("332", "Internal server error", nil)
}
