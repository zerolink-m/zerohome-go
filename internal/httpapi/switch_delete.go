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

func (s *server) serveSwitchDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(switchDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/switches/")
	if !ok || rawID == "" || rawID == "bulk" || strings.ContainsRune(rawID, '/') {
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
	result, err := s.deleteSwitch(r, repo, rawID)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) deleteSwitch(r *http.Request, repo switchDeleteRepository, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitSwitchWrite(r, now); err != nil {
		return result, err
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
	path := object{}
	id := parseItemPathInt(path, "switch_id", rawID)
	if len(path) != 0 {
		return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
	}

	// Pinned single DELETE has no request-envelope dependency.
	err = repo.DeleteSwitch(ctx, p, id)
	switch {
	case errors.Is(err, store.ErrSwitchNotManageable):
		return result, s.sessionError("189", "Удаление устройства доступно только владельцу или admin", nil)
	case errors.Is(err, store.ErrSwitchSynced):
		return result, s.sessionError("189", "Устройство синхронизировано автоматически. Удалите его в приложении провайдера или удалите соединение целиком.", nil)
	case errors.Is(err, store.ErrSwitchDeleteLocked):
		return result, s.sessionError("307", "Switch is outside the quiescent local deletion scope", nil)
	case err != nil:
		return result, s.switchReadError(err)
	}
	return cursedapi.Result{Code: "DELETED", Data: object{"switch": object{"id": id}}}, nil
}
