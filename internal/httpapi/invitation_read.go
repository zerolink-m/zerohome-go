package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/filtering"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type invitationReadRepository interface {
	ListInvitations(context.Context, store.Principal, store.RuntimeQuery, bool) ([]store.Invitation, int, error)
	GetInvitations(context.Context, store.Principal, []int64) ([]store.Invitation, error)
}

var invitationListColumns = []string{"id", "device_type", "device_id", "email", "status", "invited_by", "added_at", "updated_at"}

func (s *server) serveInvitationRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(invitationReadRepository)
	if !ok || r.Method != http.MethodGet {
		return false
	}
	const base = "/v1/invitations"
	path := strings.TrimRight(r.URL.Path, "/")
	var raw string
	var bulk bool
	if path != base {
		raw, ok = strings.CutPrefix(path, base+"/")
		if !ok {
			return false
		}
		raw, bulk = strings.CutPrefix(raw, "bulk/")
		if raw == "" || strings.ContainsRune(raw, '/') {
			return false
		}
	}
	if path != r.URL.Path {
		target := *r.URL
		target.Path, target.RawPath = path, strings.TrimRight(target.RawPath, "/")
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
	result, err := s.readInvitations(r, repo, raw, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readInvitations(r *http.Request, repo invitationReadRepository, raw string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 60, 1
	remaining, retry := s.invitationReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}

	// The Python list dependency validates the query before require_access;
	// item paths and the bulk ID parser run after authentication.
	isList := !bulk && (raw == "" || raw == "pending")
	pending := raw == "pending"
	var q runtimeQuery
	if isList {
		params, _ := url.ParseQuery(strings.ReplaceAll(r.URL.RawQuery, ";", "%3B"))
		var parseErr error
		q, parseErr = s.parseInvitationQuery(params, pending)
		if parseErr != nil {
			return result, parseErr
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if p.UserID <= 0 {
		return result, s.invitationReadError(store.ErrForbidden)
	}

	if isList {
		rows, total, err := repo.ListInvitations(ctx, p, q.RuntimeQuery, pending)
		if err != nil {
			return result, s.invitationReadError(err)
		}
		result.Code = "SUCCESS"
		if len(rows) == 0 {
			result.Code = "EMPTY_RESULT"
			rows = []store.Invitation{}
		}
		result.Data = cursedapi.Record{"invitations": rows, "settings": q.Settings(total)}
		return result, nil
	}

	var ids []int64
	if bulk {
		ids, err = s.parseInvitationBulkIDs(raw)
		if err != nil {
			return result, err
		}
	} else {
		paths := cursedapi.Record{}
		id := parseItemPathInt(paths, "id", raw)
		if len(paths) != 0 {
			return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
		}
		ids = []int64{id}
	}
	rows, err := repo.GetInvitations(ctx, p, ids)
	if err != nil {
		return result, s.invitationReadError(err)
	}
	if len(rows) != len(ids) {
		return result, s.invitationReadError(store.ErrInvitationNotFound)
	}
	for i, row := range rows {
		if row.ID != ids[i] {
			return result, s.invitationReadError(store.ErrInvitationNotFound)
		}
	}
	result.Code = "SUCCESS"
	if bulk {
		result.Data = cursedapi.Record{"invitations": rows}
	} else {
		result.Data = cursedapi.Record{"invitation": rows[0]}
	}
	return result, nil
}

func (s *server) parseInvitationQuery(params url.Values, pending bool) (runtimeQuery, error) {
	q, parseErr := parseRuntimeQuery(params, invitationListColumns, invitationListColumns)
	if parseErr != nil {
		return q, s.sessionError(parseErr.Code, parseErr.Message, cursedapi.Record{"query": parseErr.Query})
	}
	if pending && len(q.Sort) == 0 {
		if !params.Has("order") {
			q.echo["order"] = "desc"
		}
		q.echo["sort_by"] = "id"
		q.Sort = []filtering.SortTerm{{Field: "id", Desc: q.echo["order"] == "desc"}}
	}
	return q, nil
}

func (s *server) invitationReadError(err error) error {
	var invalidNumber store.InvitationSearchIntegerError
	switch {
	case errors.Is(err, store.ErrInvitationNotFound):
		return s.sessionError("215", "Приглашение не найдено", nil)
	case errors.Is(err, store.ErrUserNotFound):
		return s.sessionError("215", "Пользователь не найден", nil)
	case errors.Is(err, store.ErrForbidden):
		return s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.As(err, &invalidNumber):
		return s.sessionError("066", "Invalid query parameters", itemField("query", "search", cursedapi.Record{
			"error": "must be an integer for this column", "type": "int", "value": string(invalidNumber),
		}))
	default:
		return s.sessionFailure("read invitations")
	}
}

func (s *server) parseInvitationBulkIDs(raw string) ([]int64, error) {
	seen := make(map[string]bool)
	var ids []int64
	var outOfRange bool
	for token := range strings.SplitSeq(raw, ",") {
		token = strings.TrimFunc(token, func(r rune) bool {
			return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f
		})
		if token == "" || strings.IndexFunc(token, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
			return nil, s.sessionError("269", "Some path parameters are invalid", itemField("path", "ids", cursedapi.Record{
				"error": "must be a comma-separated list of integers", "type": "string", "value": raw,
			}))
		}
		// Deduplicate by integer value even when it cannot fit in SQL.
		token = strings.TrimLeft(token, "0")
		if seen[token] {
			continue
		}
		seen[token] = true
		var id int64
		if token != "" {
			var err error
			id, err = strconv.ParseInt(token, 10, 64)
			outOfRange = outOfRange || err != nil
		}
		ids = append(ids, id)
	}
	if len(ids) > store.MaxInvitationBulk {
		return nil, s.sessionError("132", fmt.Sprintf("At most %d ids per bulk request", store.MaxInvitationBulk), itemField("path", "ids", cursedapi.Record{
			"error": "too many ids", "max_length": store.MaxInvitationBulk, "actual_length": len(ids),
		}))
	}
	if outOfRange {
		return nil, s.invitationReadError(store.ErrInvitationNotFound)
	}
	return ids, nil
}
