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

type connectionDeleteRepository interface {
	DeleteConnection(context.Context, store.Principal, int64) error
	DeleteConnections(context.Context, store.Principal, []int64, bool) ([]error, error)
}

func (s *server) serveConnectionDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(connectionDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/connections/")
	rawID, bulk := strings.CutPrefix(rawID, "bulk/")
	if !ok || rawID == "" || !bulk && rawID == "bulk" || strings.ContainsRune(rawID, '/') {
		return false
	}
	return s.serveConnectionWrite(w, r, &s.connectionWriteLimit, path, trailingSlash, func(now time.Time) (cursedapi.Result, error) {
		return s.deleteConnection(r, repo, rawID, bulk, now)
	})
}

func (s *server) deleteConnection(r *http.Request, repo connectionDeleteRepository, rawID string, bulk bool, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	var partial bool
	if bulk {
		var err error
		partial, err = s.sessionDeleteOptions(r)
		if err != nil {
			return result, err
		}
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
	if bulk {
		ids, err := s.parseBulkDeleteIDs(rawID, store.MaxConnectionBulk)
		if err != nil {
			return result, err
		}
		return s.deleteConnectionBatch(ctx, repo, p, ids, partial)
	}
	path := object{}
	id := parseItemPathInt(path, "connection_id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Request validation failed", object{"path": path})
	}

	// Pinned single DELETE has no request-envelope dependency.
	if err := repo.DeleteConnection(ctx, p, id); err != nil {
		return result, s.connectionDeleteError(err)
	}
	return cursedapi.Result{Code: "DELETED", Data: object{"connection": object{"id": id}}}, nil
}

func connectionDeleteFailure(err error) (code, detail string) {
	switch {
	case errors.Is(err, store.ErrConnectionNotManageable):
		return "189", "Удаление соединения доступно только владельцу или admin"
	case errors.Is(err, store.ErrConnectionDeleteLocked):
		return "307", "Connection is outside the quiescent deletion scope"
	case errors.Is(err, store.ErrConnectionNotFound):
		return "215", "Соединение не найдено"
	default:
		return "", ""
	}
}

func (s *server) connectionDeleteError(err error) error {
	if code, detail := connectionDeleteFailure(err); code != "" {
		return s.sessionError(code, detail, nil)
	}
	if errors.Is(err, store.ErrForbidden) {
		return s.connectionReadError(err)
	}
	return s.sessionFailure("delete connection")
}

func (s *server) deleteConnectionBatch(ctx context.Context, repo connectionDeleteRepository, p store.Principal, ids []bulkDeleteID, partial bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	sqlIDs := make([]int64, len(ids))
	for i, id := range ids {
		sqlIDs[i] = id.sqlID
	}
	outcomes, err := repo.DeleteConnections(ctx, p, sqlIDs, partial)
	if err != nil {
		return result, s.connectionDeleteError(err)
	}
	if len(outcomes) != len(ids) {
		return result, s.sessionFailure("delete connections: invalid result count")
	}
	succeeded := make([]object, 0, len(ids))
	var failed []object
	var cause, first string
	for i, err := range outcomes {
		id := ids[i].value
		if err == nil {
			succeeded = append(succeeded, object{"id": id})
			continue
		}
		code, detail := connectionDeleteFailure(err)
		if !partial || code == "" {
			return result, s.connectionDeleteError(err)
		}
		if cause == "" {
			cause, first = code, detail
		} else if code != cause {
			cause = "269"
		}
		failed = append(failed, object{"id": id, "error": object{"error": detail}})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "DELETED", Data: object{"connections": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_DELETED", Data: object{"connections": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.sessionError(cause, first, nil)
	}
	return result, nil
}
