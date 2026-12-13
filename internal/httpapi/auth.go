package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const authPrefix = "/v1/auth/"

type accountRepository interface {
	Login(context.Context, string, string, string, string, time.Time) (string, error)
	Register(context.Context, string, string, string, string, string, string, time.Time) (int64, string, error)
	RefreshLegacy(context.Context, int64, int64, string, string, time.Time) (string, error)
	Logout(context.Context, store.Principal) error
}

// AuthConfig provides independent keys for legacy exchange and share links.
type AuthConfig struct {
	LegacySessionSecret string
	LegacyAlgorithm     string
	ShareSecret         string
	ShareMinTTL         int64
	ShareMaxTTL         int64
	WebRTCICE           store.WebRTCICEConfig
	WebRTCICEEnabled    bool
	// TrustProxyRealIP must be enabled only behind an ingress that overwrites X-Real-IP.
	TrustProxyRealIP bool
}

func (s *server) registerAuth(repo accountRepository) error {
	s.authRoutes = map[string]struct{}{}
	e := &authEndpoints{s: s, repo: repo}
	for _, rt := range []struct {
		name             string
		handler          cursedapi.Handler
		capacity, refill float64
		denyCode         string
	}{
		{"login", e.login, 5, 1.0 / 60, "319"},
		{"register", e.register, 3, 0.3 / 60, "321"},
		{"new-refresh", e.refresh, 20, 20.0 / 60, "321"},
		{"logout", e.logout, 30, 30.0 / 60, "321"},
	} {
		path := authPrefix + rt.name
		var limit pointLimiter
		if err := s.api.Action(http.MethodPost, path, s.withMetadata(func(c *cursedapi.Context) (any, error) {
			r := c.Request
			now := s.now()
			remaining, retry := limit.take(s.clientIP(r), now, rt.capacity, rt.refill)
			if retry > 0 {
				info := r.Context().Value(requestKey{}).(requestInfo)
				writeLimitHeaders(info.overrides, now, remaining, retry, rt.capacity, rt.refill)
				return nil, s.sessionError(rt.denyCode, "Слишком много запросов, попробуйте позже", nil)
			}
			return rt.handler(c)
		})); err != nil {
			return err
		}
		if err := s.registerEndpointDiscovery(path, http.MethodPost, s.authContract(rt.name)); err != nil {
			return err
		}
		s.authRoutes[path] = struct{}{}
	}
	return nil
}

func (s *server) serveAuth(w http.ResponseWriter, r *http.Request) bool {
	path, schema := discoveryTarget(r.URL.Path)
	if _, ok := s.authRoutes[path]; !ok {
		return false
	}
	if schema {
		s.serveEndpointSchema(w, r)
		return true
	}
	switch r.Method {
	case http.MethodPost, http.MethodOptions:
		s.api.ServeHTTP(w, r)
	default:
		w.Header().Set("Allow", "OPTIONS, POST")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
	}
	return true
}

type authEndpoints struct {
	s    *server
	repo accountRepository
}

func (e *authEndpoints) login(c *cursedapi.Context) (any, error) {
	in, err := e.s.authInput(c.Request, false)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()
	token, err := e.repo.Login(ctx, in.email, in.password, c.Request.UserAgent(), e.s.clientIP(c.Request), e.s.now())
	switch {
	case err == nil:
		return cursedapi.Result{Code: "AUTHORIZED", Data: cursedapi.Record{"token": token}}, nil
	case errors.Is(err, store.ErrBadCredentials):
		return nil, e.s.sessionError("113", "Неверный email или пароль", nil)
	default:
		return nil, e.s.sessionFailure("login")
	}
}

func (e *authEndpoints) register(c *cursedapi.Context) (any, error) {
	in, err := e.s.authInput(c.Request, true)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()
	id, token, err := e.repo.Register(ctx, in.name, in.surname, in.email, in.password, c.Request.UserAgent(), e.s.clientIP(c.Request), e.s.now())
	switch {
	case err == nil:
		return cursedapi.Result{Code: "CREATED", Data: cursedapi.Record{"user": cursedapi.Record{"id": id}, "token": token}}, nil
	case errors.Is(err, store.ErrEmailTaken):
		return nil, e.s.sessionError("115", "Email уже занят", nil)
	default:
		return nil, e.s.sessionFailure("register")
	}
}

func (e *authEndpoints) refresh(c *cursedapi.Context) (any, error) {
	r := c.Request
	raw, err := e.s.extractBearer(r)
	if err != nil {
		return nil, err
	}
	now := e.s.now()
	uid, sid, err := e.s.verifyLegacy(raw, now)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	token, err := e.repo.RefreshLegacy(ctx, uid, sid, r.UserAgent(), e.s.clientIP(r), now)
	switch {
	case err == nil:
		return cursedapi.Result{Code: "TOKEN_REFRESHED", Data: cursedapi.Record{"token": token}}, nil
	case errors.Is(err, store.ErrLegacyUnavailable):
		return nil, e.s.sessionError("167", "Сессия не найдена или уже обновлена", nil)
	case errors.Is(err, store.ErrLegacyConflict):
		return nil, e.s.sessionError("167", "Сессия уже обновлена или отозвана", nil)
	case errors.Is(err, store.ErrTokenExpired):
		return nil, e.s.sessionError("170", "Сессия истекла", nil)
	case errors.Is(err, store.ErrUserAgentMismatch):
		return nil, e.s.sessionError("167", "User-Agent не совпадает с сессией — сессия удалена", nil)
	default:
		return nil, e.s.sessionFailure("exchange legacy session")
	}
}

func (e *authEndpoints) logout(c *cursedapi.Context) (any, error) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()
	p, err := e.s.authenticateSession(ctx, c.Request, e.s.now())
	if err != nil {
		return nil, err
	}
	if err := e.repo.Logout(ctx, p); err != nil {
		return nil, e.s.sessionFailure("logout")
	}
	return cursedapi.Result{Code: "LOGGED_OUT", Data: cursedapi.Record{"session": cursedapi.Record{"id": p.SessionID}}}, nil
}
