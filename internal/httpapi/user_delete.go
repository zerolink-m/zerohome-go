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

type userDeleteRepository interface {
	DeleteUser(context.Context, store.Principal, int64) error
	DeleteUsers(context.Context, store.Principal, []int64) (int64, error)
}

// The caller must gate this handler behind an explicit, default-off opt-in.
func (s *server) serveUserDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(userDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	rawID, ok := strings.CutPrefix(path, "/v1/users/")
	rawID, bulk := strings.CutPrefix(rawID, "bulk/")
	if !ok || rawID == "" || strings.ContainsRune(rawID, '/') {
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
	result, err := s.deleteUser(r, repo, rawID, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) deleteUser(r *http.Request, repo userDeleteRepository, rawID string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.userWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	// The pinned optional Request-envelope dependency runs before bearer auth.
	// Options are validated but never turn a single DELETE into partial work.
	partial, err := s.sessionDeleteOptions(r)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if p.UserID <= 0 || p.Role != "admin" {
		return result, s.userCreateForbidden()
	}
	var ids []int64
	if bulk {
		ids, err = s.parseBulkSessionIDs(rawID)
		if err != nil {
			return result, err
		}
	} else {
		path := object{}
		ids = []int64{parseItemPathInt(path, "id", rawID)}
		if len(path) != 0 {
			return result, s.sessionError("269", "Some path parameters are invalid", object{"path": path})
		}
	}
	if s.streamManager != nil || s.localHLS != nil || s.webRTCSource != nil {
		return result, s.sessionError("307", "User deletion is unavailable while live media is configured", nil)
	}
	if !bulk {
		id := ids[0]
		if err := repo.DeleteUser(ctx, p, id); err != nil {
			return result, s.userDeleteFailure(id, err)
		}
		return cursedapi.Result{Code: "DELETED", Data: object{"user": object{"id": id}}}, nil
	}
	if !partial {
		if id, err := repo.DeleteUsers(ctx, p, ids); err != nil {
			return result, s.userDeleteFailure(id, err)
		}
	}
	succeeded := make([]object, 0, len(ids))
	failed := make([]object, 0)
	var commonCause, firstDetail string
	for _, id := range ids {
		var itemErr error
		if partial {
			// Each transaction rechecks the actor and credential. Never continue
			// after authorization loss or an unexpected database failure.
			itemErr = repo.DeleteUser(ctx, p, id)
		}
		if itemErr == nil {
			succeeded = append(succeeded, object{"id": id})
			continue
		}
		mapped := s.userDeleteFailure(id, itemErr)
		if !errors.Is(itemErr, store.ErrUserNotFound) && !errors.Is(itemErr, store.ErrUserDeleteLocked) && !errors.Is(itemErr, store.ErrUserDeleteSelf) {
			return result, mapped
		}
		var actionErr *cursedapi.Error
		if !errors.As(mapped, &actionErr) {
			return result, mapped
		}
		cause := s.api.Profile.Code(actionErr.Name).Number
		if len(failed) == 0 {
			commonCause, firstDetail = cause, actionErr.Detail
		} else if commonCause != cause {
			commonCause = "269"
		}
		failed = append(failed, object{"id": id, "error": userMutationErrorObject(actionErr)})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "DELETED", Data: object{"users": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_DELETED", Data: object{"users": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.sessionError(commonCause, firstDetail, nil)
	}
	return result, nil
}

func (s *server) userDeleteFailure(id int64, err error) error {
	switch {
	case errors.Is(err, store.ErrForbidden):
		return s.userCreateForbidden()
	case errors.Is(err, store.ErrTokenInvalid):
		return s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.Is(err, store.ErrUserNotFound):
		return s.sessionError("215", "Пользователь не найден", itemField("path", "id", cursedapi.Record{
			"error": "object not found", "type": "int", "value": id,
		}))
	case errors.Is(err, store.ErrUserDeleteSelf):
		return s.sessionError("307", "The acting administrator cannot delete their own account", nil)
	case errors.Is(err, store.ErrUserDeleteLocked):
		return s.sessionError("307", "User has dependencies that require lifecycle cleanup", nil)
	default:
		return s.sessionFailure("delete user")
	}
}
