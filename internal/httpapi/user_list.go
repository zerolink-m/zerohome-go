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

type userListRepository interface {
	ListUserProfiles(context.Context, store.Principal, listquery.Query) ([]store.UserProfile, int64, error)
}

func (s *server) serveUserList(w http.ResponseWriter, r *http.Request) bool {
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	if path != "/v1/users" || r.Method != http.MethodGet {
		return false
	}
	repo, ok := s.sessions.(userListRepository)
	if !ok {
		return false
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
	result, err := s.listUsers(r, repo)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) listUsers(r *http.Request, repo userListRepository) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const readCapacity, readRefill = 60, 1
	remaining, retry := s.sessionReadLimit.take(s.clientIP(r), now, readCapacity, readRefill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, readCapacity, readRefill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	// Starlette treats semicolons as ordinary query value characters.
	params, _ := url.ParseQuery(strings.ReplaceAll(r.URL.RawQuery, ";", "%3B"))
	queryErr := func(err *listquery.Error) error {
		return s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
	}
	q, parseErr := listquery.ParseUsers(params)
	if parseErr != nil {
		return result, queryErr(parseErr)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if parseErr := q.ResolveUserSearch(); parseErr != nil {
		return result, queryErr(parseErr)
	}
	rows, total, err := repo.ListUserProfiles(ctx, p, q)
	if errors.Is(err, store.ErrForbidden) {
		return result, s.sessionError("189", "Нет доступа к этому пользователю", nil)
	}
	if err != nil {
		// Do not log profile values or driver errors that might contain them.
		slog.Error("user list database operation failed")
		return result, s.sessionError("332", "Internal server error", nil)
	}
	code := "SUCCESS"
	if len(rows) == 0 {
		code = "EMPTY_RESULT"
		rows = []store.UserProfile{}
	}
	return cursedapi.Result{Code: code, Data: cursedapi.Record{"users": rows, "settings": q.Settings(int(total))}}, nil
}
