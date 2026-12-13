package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type userReadRepository interface {
	GetUserProfiles(context.Context, store.Principal, []int64) ([]store.UserProfile, error)
}

func (s *server) serveUserRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(userReadRepository)
	if !ok || r.Method == http.MethodOptions {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/users/")
	if !ok {
		return false
	}
	rawID, bulk := strings.CutPrefix(path, "bulk/")
	if rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	result, err := s.readUsers(r, repo, rawID, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readUsers(r *http.Request, repo userReadRepository, rawID string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	// Python user and session reads share the same users_read budget.
	const readCapacity, readRefill = 60, 1
	remaining, retry := s.sessionReadLimit.take(s.clientIP(r), now, readCapacity, readRefill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, readCapacity, readRefill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}

	var ids []int64
	switch {
	case bulk:
		// Both bulk read routes use the same upstream parse_ids semantics and limit.
		ids, err = s.parseBulkSessionIDs(rawID)
		if err != nil {
			return result, err
		}
	case rawID == "me":
		ids = []int64{p.UserID}
	default:
		paths := cursedapi.Record{}
		id := parseItemPathInt(paths, "id", rawID)
		if len(paths) != 0 {
			return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
		}
		ids = []int64{id}
	}
	forbidden := func() error {
		return s.sessionError("189", "Нет доступа к этому пользователю", nil)
	}
	for _, id := range ids {
		if p.UserID <= 0 || (p.UserID != id && p.Role != "admin") {
			return result, forbidden()
		}
	}
	rows, err := repo.GetUserProfiles(ctx, p, ids)
	if errors.Is(err, store.ErrForbidden) {
		return result, forbidden()
	}
	if err != nil {
		// Don't log database errors or profile values, which may contain secrets.
		slog.Error("user profile database operation failed")
		return result, s.sessionError("332", "Internal server error", nil)
	}
	if !bulk {
		if len(rows) == 0 {
			return result, s.sessionError("215", "Пользователь не найден", itemField("path", "id", cursedapi.Record{
				"error": "object not found", "type": "int", "value": ids[0],
			}))
		}
		return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"user": rows[0]}}, nil
	}
	if len(rows) != len(ids) {
		found := make(map[int64]bool, len(rows))
		for _, row := range rows {
			found[row.ID] = true
		}
		var missing []int64
		for _, id := range ids {
			if !found[id] {
				missing = append(missing, id)
			}
		}
		slices.Sort(missing)
		values := make([]string, len(missing))
		for i, id := range missing {
			values[i] = strconv.FormatInt(id, 10)
		}
		return result, s.sessionError("215", "Пользователи не найдены", itemField("path", "ids", cursedapi.Record{
			"error": "objects not found", "value": strings.Join(values, ","),
		}))
	}
	return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"users": rows}}, nil
}
