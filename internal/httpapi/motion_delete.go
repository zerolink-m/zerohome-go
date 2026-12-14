package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type motionEventDeleteRepository interface {
	DeleteMotionEvent(context.Context, store.Principal, int64, string, string) error
}

func (s *server) serveMotionEventDelete(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(motionEventDeleteRepository)
	if !ok || r.Method != http.MethodDelete {
		return false
	}
	path, slash := strings.CutSuffix(r.URL.Path, "/")
	raw, ok := strings.CutPrefix(path, "/v1/motion_events/")
	if !ok || raw == "" || strings.ContainsRune(raw, '/') {
		return false
	}
	return s.serveLimitedWrite(w, r, &s.motionDeleteLimit, path, slash, func(now time.Time) (result cursedapi.Result, err error) {
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		if len(r.Header.Values("Authorization")) > 1 || len(r.Header.Values("User-Agent")) > 1 {
			return result, s.sessionError("167", "Токен невалиден или отозван", nil)
		}
		token, err := s.extractBearer(r)
		if err != nil {
			return result, err
		}
		p, err := s.authenticateBearer(ctx, r, token, now)
		if err != nil {
			return result, err
		}
		if p.UserID <= 0 || p.SessionID <= 0 || p.Role != "user" && p.Role != "admin" {
			return result, s.sessionError("167", "Токен невалиден или отозван", nil)
		}
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
			return result, s.sessionError("269", "Request validation failed", itemField("path", "event_id", object{"error": "expected a positive decimal integer", "type": "int"}))
		}
		err = repo.DeleteMotionEvent(ctx, p, id, token, r.UserAgent())
		switch {
		case err == nil:
			return cursedapi.Result{Code: "DELETED", Data: object{"motion_event": object{"id": id}}}, nil
		case errors.Is(err, store.ErrTokenInvalid):
			return result, s.sessionError("167", "Токен невалиден или отозван", nil)
		case errors.Is(err, store.ErrMotionEventDeleteLocked):
			return result, s.sessionError("307", "Motion event is outside the quiescent deletion scope", nil)
		case errors.Is(err, store.ErrMotionEventNotFound), errors.Is(err, store.ErrForbidden):
			return result, s.motionReadError(err)
		default:
			return result, s.sessionFailure("delete motion event")
		}
	})
}
