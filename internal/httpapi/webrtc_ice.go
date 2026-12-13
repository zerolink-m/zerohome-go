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

const webRTCICEPath = "/v1/webrtc/ice"

func (s *server) serveWebRTCICE(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.Path != webRTCICEPath || s.sessions == nil {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	result, err := s.readWebRTCICE(r)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readWebRTCICE(r *http.Request) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 60, 1
	remaining, retry := s.webrtcICELimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	raw, err := s.extractBearer(r)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	// Opaque session tokens cannot contain dots. Never fall back to another
	// credential after a failed auth check or accept a query-string credential.
	var share ShareToken
	if !strings.ContainsRune(raw, '.') {
		p, err := s.authenticateSession(ctx, r, now)
		if err != nil {
			return result, err
		}
		if p.UserID <= 0 || p.SessionID <= 0 {
			return result, s.sessionError("167", "Токен невалиден или отозван", nil)
		}
	} else {
		repo, _ := s.sessions.(ShareAccessRepository)
		share, err = s.authConfig.AuthorizeShareICE(ctx, repo, raw, now)
		switch {
		case errors.Is(err, ErrShareTokenInvalid):
			return result, s.sessionError("167", "Токен невалиден или отозван", nil)
		case errors.Is(err, ErrShareTokenExpired):
			return result, s.sessionError("170", "Токен истёк", nil)
		case errors.Is(err, ErrShareScopeMismatch):
			return result, s.sessionError("167", "Токен доступа не подходит для этого ресурса", nil)
		case errors.Is(err, store.ErrShareNotFound):
			return result, s.sessionError("167", "Ссылка доступа отозвана или невалидна", nil)
		case err != nil:
			return result, s.sessionFailure("authorize WebRTC ICE share")
		}
	}
	if ctx.Err() != nil {
		return result, s.sessionFailure("authorize WebRTC ICE")
	}
	issuedAt := s.now()
	if share.ID != 0 && share.ExpiresAt <= issuedAt.Unix() {
		return result, s.sessionError("170", "Токен истёк", nil)
	}
	ice, err := s.authConfig.WebRTCICE.ClientICE(issuedAt, share.ExpiresAt)
	if err != nil {
		return result, s.sessionFailure("build WebRTC ICE")
	}
	return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"ice": ice}}, nil
}
