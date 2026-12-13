package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type invitationBulkDeleteRepository interface {
	DeleteInvitations(context.Context, store.Principal, []int64) error
}

func (s *server) serveInvitationBulkDelete(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodDelete {
		return false
	}
	repo, ok := s.sessions.(invitationBulkDeleteRepository)
	if !ok {
		return false
	}
	path := strings.TrimRight(r.URL.Path, "/")
	raw, ok := strings.CutPrefix(path, "/v1/invitations/bulk/")
	if !ok || raw == "" || strings.ContainsRune(raw, '/') {
		return false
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
	result, err := s.invitationBulkDelete(r, repo, raw)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) invitationBulkDelete(r *http.Request, repo invitationBulkDeleteRepository, raw string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.invitationWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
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
	if p.UserID <= 0 {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	ids, err := s.parseInvitationBulkDeleteIDs(raw)
	if err != nil {
		return result, err
	}

	succeeded := make([]object, 0, len(ids))
	if !partial {
		sqlIDs := make([]int64, len(ids))
		for i, id := range ids {
			sqlIDs[i] = id.sqlID
			succeeded = append(succeeded, object{"id": id.value})
		}
		if err := repo.DeleteInvitations(ctx, p, sqlIDs); err != nil {
			return result, s.invitationWriteError("delete", err)
		}
		return cursedapi.Result{Code: "DELETED", Data: object{"invitations": succeeded}}, nil
	}

	var first error
	failed := make([]object, 0)
	for _, id := range ids {
		err := repo.DeleteInvitations(ctx, p, []int64{id.sqlID})
		if err == nil {
			succeeded = append(succeeded, object{"id": id.value})
			continue
		}
		mapped := s.invitationWriteError("delete", err)
		if !errors.Is(err, store.ErrInvitationWriteNotFound) && !errors.Is(err, store.ErrUserNotFound) && !errors.Is(err, store.ErrInvitationWriteForbidden) {
			// As in Python, unexpected failures abort the request, but cannot
			// roll back any prior per-item commits.
			return result, mapped
		}
		if first == nil {
			first = mapped
		}
		var actionErr *cursedapi.Error
		if !errors.As(mapped, &actionErr) {
			return result, mapped
		}
		failed = append(failed, object{"id": id.value, "error": object{"error": actionErr.Detail}})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "DELETED", Data: object{"invitations": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_DELETED", Data: object{"invitations": object{
		"succeeded": succeeded, "failed": failed,
	}}}
	if len(succeeded) == 0 {
		return result, first
	}
	return result, nil
}

type invitationBulkDeleteID struct {
	value json.Number
	sqlID int64
}

// Unlike bulk GET, partial DELETE must preserve even an out-of-range Python
// integer in the failed array. Keep that value distinct from its SQL sentinel.
func (s *server) parseInvitationBulkDeleteIDs(raw string) ([]invitationBulkDeleteID, error) {
	seen := make(map[string]bool)
	var ids []invitationBulkDeleteID
	for token := range strings.SplitSeq(raw, ",") {
		token = strings.TrimFunc(token, func(r rune) bool {
			return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f
		})
		if token == "" || strings.IndexFunc(token, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
			return nil, s.sessionError("269", "Some path parameters are invalid", itemField("path", "ids", cursedapi.Record{
				"error": "must be a comma-separated list of integers", "type": "string", "value": raw,
			}))
		}
		token = strings.TrimLeft(token, "0")
		if token == "" {
			token = "0"
		}
		if seen[token] {
			continue
		}
		seen[token] = true
		id, err := strconv.ParseInt(token, 10, 64)
		if err != nil {
			id = -1 // negative IDs cannot come from the path; store treats this as missing
		}
		ids = append(ids, invitationBulkDeleteID{value: json.Number(token), sqlID: id})
	}
	if len(ids) > store.MaxInvitationBulk {
		return nil, s.sessionError("132", fmt.Sprintf("At most %d ids per bulk request", store.MaxInvitationBulk), itemField("path", "ids", cursedapi.Record{
			"error": "too many ids", "max_length": store.MaxInvitationBulk, "actual_length": len(ids),
		}))
	}
	return ids, nil
}
