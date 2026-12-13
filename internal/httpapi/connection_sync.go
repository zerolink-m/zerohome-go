package httpapi

import (
	"context"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type connectionSyncRepository interface {
	SyncConnection(context.Context, store.Principal, int64) (store.ConnectionMetadata, error)
}

func (s *server) serveConnectionSync(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(connectionSyncRepository)
	if !ok || r.Method != http.MethodPost {
		return false
	}
	path, slash := strings.CutSuffix(r.URL.Path, "/")
	item, prefix := strings.CutPrefix(path, "/v1/connections/")
	raw, suffix := strings.CutSuffix(item, "/sync")
	if !prefix || !suffix || raw == "" || strings.Contains(raw, "/") {
		return false
	}
	return s.serveConnectionWrite(w, r, &s.connectionWriteLimit, path, slash, func(now time.Time) (cursedapi.Result, error) {
		var zero cursedapi.Result
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		p, err := s.authenticateSession(ctx, r, now)
		if err != nil {
			return zero, err
		}
		if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
			return zero, s.connectionReadError(store.ErrForbidden)
		}
		paths := object{}
		id := parseItemPathInt(paths, "connection_id", raw)
		if len(paths) != 0 {
			return zero, s.sessionError("269", "Request validation failed", object{"path": paths})
		}
		row, err := repo.SyncConnection(ctx, p, id)
		switch err {
		case store.ErrConnectionNotFound, store.ErrForbidden:
			return zero, s.connectionReadError(err)
		case store.ErrConnectionDisabled:
			return zero, s.sessionError("398", "Соединение отключено (enabled=0)", nil)
		case nil:
			if row.ID != id || row.UID != p.UserID || row.Provider != "tuya_cloud" || row.Enabled != 1 || row.Status != "online" || row.LastSyncedAt == nil || row.LastSyncError != nil {
				return zero, s.sessionFailure("invalid connection sync projection")
			}
			return cursedapi.Result{Code: "SUCCESS", Data: object{"connection": row.ForPrincipal(p)}}, nil
		default:
			return zero, s.sessionError("373", "Connection synchronization unavailable", nil)
		}
	})
}
