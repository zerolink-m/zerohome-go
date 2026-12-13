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

type switchDeleteRepository interface {
	DeleteSwitch(context.Context, store.Principal, int64) error
}

type switchBulkDeleteRepository interface {
	DeleteSwitches(context.Context, store.Principal, []int64, bool) ([]error, error)
}

func (s *server) serveSwitchDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(switchDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/switches/")
	rawID, bulk := strings.CutPrefix(rawID, "bulk/")
	if !ok || rawID == "" || !bulk && rawID == "bulk" || strings.ContainsRune(rawID, '/') {
		return false
	}
	if _, ok := repo.(switchBulkDeleteRepository); bulk && !ok {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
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
	result, err := s.deleteSwitch(r, repo, rawID, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) deleteSwitch(r *http.Request, repo switchDeleteRepository, rawID string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitSwitchWrite(r, now); err != nil {
		return result, err
	}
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
		ids, err := s.parseBulkDeleteIDs(rawID, store.MaxSwitchBulk)
		if err != nil {
			return result, err
		}
		return s.deleteSwitchBatch(ctx, repo.(switchBulkDeleteRepository), p, ids, partial)
	}
	path := object{}
	id := parseItemPathInt(path, "switch_id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}

	// Pinned single DELETE has no request-envelope dependency.
	if err := repo.DeleteSwitch(ctx, p, id); err != nil {
		return result, s.switchDeleteError(err)
	}
	return cursedapi.Result{Code: "DELETED", Data: object{"switch": object{"id": id}}}, nil
}

func switchDeleteFailure(err error) (code, detail string) {
	switch {
	case errors.Is(err, store.ErrSwitchNotManageable):
		return "189", "Удаление устройства доступно только владельцу или admin"
	case errors.Is(err, store.ErrSwitchSynced):
		return "189", "Устройство синхронизировано автоматически. Удалите его в приложении провайдера или удалите соединение целиком."
	case errors.Is(err, store.ErrSwitchDeleteLocked):
		return "307", "Switch is outside the quiescent local deletion scope"
	case errors.Is(err, store.ErrSwitchNotFound):
		return "215", "Устройство не найдено"
	default:
		return "", ""
	}
}

func (s *server) switchDeleteError(err error) error {
	if code, detail := switchDeleteFailure(err); code != "" {
		return s.sessionError(code, detail, nil)
	}
	return s.switchReadError(err)
}

func (s *server) deleteSwitchBatch(ctx context.Context, repo switchBulkDeleteRepository, p store.Principal, ids []bulkDeleteID, partial bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	sqlIDs := make([]int64, len(ids))
	for i, id := range ids {
		sqlIDs[i] = id.sqlID
	}
	outcomes, err := repo.DeleteSwitches(ctx, p, sqlIDs, partial)
	if err != nil {
		return result, s.switchDeleteError(err)
	}
	if len(outcomes) != len(ids) {
		return result, s.sessionFailure("delete switches: invalid result count")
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
		code, detail := switchDeleteFailure(err)
		if !partial || code == "" {
			return result, s.switchDeleteError(err)
		}
		if cause == "" {
			cause, first = code, detail
		} else if code != cause {
			cause = "269"
		}
		failed = append(failed, object{"id": id, "error": object{"error": detail}})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "DELETED", Data: object{"switches": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_DELETED", Data: object{"switches": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.sessionError(cause, first, nil)
	}
	return result, nil
}
