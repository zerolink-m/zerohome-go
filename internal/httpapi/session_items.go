package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// A type assertion keeps list-only SessionRepository implementations working.
type sessionItemRepository interface {
	GetSessionItems(context.Context, store.Principal, int64, []int64, time.Time) ([]store.Session, error)
	DeleteSessionItems(context.Context, store.Principal, int64, []int64, bool, time.Time) ([]int64, []int64, error)
}

func (s *server) serveSessionItems(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(sessionItemRepository)
	if !ok || r.Method == http.MethodOptions {
		return false
	}
	rest, ok := strings.CutPrefix(r.URL.Path, "/v1/users/")
	if !ok {
		return false
	}
	uid, rest, ok := strings.Cut(rest, "/sessions/")
	if !ok || uid == "" || strings.ContainsRune(uid, '/') {
		return false
	}
	canonical := strings.TrimRight(rest, "/")
	ids, bulk := strings.CutPrefix(canonical, "bulk/")
	if ids == "" || strings.ContainsRune(ids, '/') {
		return false
	}
	if canonical != rest {
		// The Python router redirects slash variants before dependencies run.
		target := *r.URL
		target.Path = strings.TrimRight(target.Path, "/")
		target.RawPath = strings.TrimRight(target.RawPath, "/")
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
	if r.Method != http.MethodGet && r.Method != http.MethodDelete {
		// GET is the first matching route for unsupported methods upstream.
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	result, err := s.sessionItems(r, repo, uid, ids, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) sessionItems(r *http.Request, repo sessionItemRepository, rawUID, rawIDs string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	limiter, capacity, refill := &s.sessionReadLimit, 60., 1.
	if r.Method == http.MethodDelete {
		limiter, capacity, refill = &s.userWriteLimit, 20., 20./60.
	}
	remaining, retry := limiter.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}

	var partial bool
	if r.Method == http.MethodDelete {
		var err error
		partial, err = s.sessionDeleteOptions(r)
		if err != nil {
			return result, err
		}
	}
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}

	paths := cursedapi.Record{}
	uid := parseItemPathInt(paths, "user_id", rawUID)
	var ids []int64
	if !bulk {
		ids = []int64{parseItemPathInt(paths, "id", rawIDs)}
	}
	if len(paths) != 0 {
		return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}
	if bulk {
		ids, err = s.parseBulkSessionIDs(rawIDs)
		if err != nil {
			return result, err
		}
	}
	if p.UserID <= 0 || (p.UserID != uid && p.Role != "admin") {
		return result, s.sessionItemFailure(store.ErrForbidden, uid, "authorize")
	}

	if r.Method == http.MethodGet {
		rows, err := repo.GetSessionItems(ctx, p, uid, ids, now)
		if err != nil {
			return result, s.sessionItemFailure(err, uid, "get")
		}
		if !bulk {
			if len(rows) == 0 {
				return result, s.missingSessionItem(ids[0])
			}
			return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"session": rows[0]}}, nil
		}
		if len(rows) != len(ids) {
			found := make(map[int64]bool, len(rows))
			for _, row := range rows {
				found[row.ID] = true
			}
			var missing []int64
			for _, id := range ids {
				if !found[id] {
					missing = append(missing, id)
				}
			}
			slices.Sort(missing)
			values := make([]string, len(missing))
			for i, id := range missing {
				values[i] = strconv.FormatInt(id, 10)
			}
			return result, s.sessionError("215", "Сессии не найдены", itemField("path", "ids", cursedapi.Record{
				"error": "objects not found", "value": strings.Join(values, ","),
			}))
		}
		return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"sessions": rows}}, nil
	}

	deleted, missing, err := repo.DeleteSessionItems(ctx, p, uid, ids, bulk && partial, now)
	if err != nil {
		return result, s.sessionItemFailure(err, uid, "delete")
	}
	if len(missing) != 0 && (!bulk || !partial) {
		return result, s.missingSessionItem(missing[0])
	}
	if !bulk {
		return cursedapi.Result{Code: "DELETED", Data: cursedapi.Record{"session": sessionIDResult{ID: ids[0]}}}, nil
	}
	succeeded := make([]sessionIDResult, 0, len(deleted))
	for _, id := range deleted {
		succeeded = append(succeeded, sessionIDResult{ID: id})
	}
	if len(missing) == 0 {
		return cursedapi.Result{Code: "DELETED", Data: cursedapi.Record{"sessions": succeeded}}, nil
	}
	failed := make([]cursedapi.Record, 0, len(missing))
	for _, id := range missing {
		failure := missingSessionItemPath(id)
		failure["error"] = sessionItemMissingMessage
		failed = append(failed, cursedapi.Record{"id": id, "error": failure})
	}
	result = cursedapi.Result{Code: "PARTIALLY_DELETED", Data: cursedapi.Record{"sessions": cursedapi.Record{
		"succeeded": succeeded, "failed": failed,
	}}}
	if len(succeeded) == 0 {
		return result, s.sessionError("215", sessionItemMissingMessage, nil)
	}
	return result, nil
}

type sessionIDResult struct {
	ID int64 `json:"id"`
}

const sessionItemMissingMessage = "Сессия не найдена"

func missingSessionItemPath(id int64) cursedapi.Record {
	return itemField("path", "id", cursedapi.Record{"error": "object not found", "type": "int", "value": id})
}

func (s *server) missingSessionItem(id int64) error {
	return s.sessionError("215", sessionItemMissingMessage, missingSessionItemPath(id))
}

func (s *server) sessionItemFailure(err error, uid int64, operation string) error {
	switch {
	case errors.Is(err, store.ErrForbidden):
		return s.sessionError("189", "Доступ к чужим сессиям запрещён", nil)
	case errors.Is(err, store.ErrUserNotFound):
		return s.sessionError("215", "Пользователь не найден", sessionPathError("object not found", uid))
	default:
		return s.sessionFailure(operation)
	}
}

func itemField(section, name string, field cursedapi.Record) cursedapi.Record {
	return cursedapi.Record{section: cursedapi.Record{name: field}}
}

// FastAPI's typed integer path parameters accept underscores between digits
// and an all-zero fractional part. The separate bulk parser accepts digits only.
var sessionItemPathInt = regexp.MustCompile(`^[+-]?[0-9](?:_?[0-9])*(?:\.0+)?$`)

func parseItemPathInt(paths cursedapi.Record, name, raw string) int64 {
	s := strings.TrimSpace(raw)
	whole, _, _ := strings.Cut(s, ".")
	id, err := strconv.ParseInt(strings.ReplaceAll(whole, "_", ""), 10, 64)
	if err != nil || !sessionItemPathInt.MatchString(s) {
		value := raw
		if runes := []rune(raw); len(runes) > 200 {
			value = string(runes[:200]) + "..."
		}
		paths[name] = cursedapi.Record{
			"error": "Input should be a valid integer, unable to parse string as an integer",
			"type":  "int", "actual_type": "string", "value": value,
		}
	}
	return id
}

func (s *server) parseBulkSessionIDs(raw string) ([]int64, error) {
	invalid := func() ([]int64, error) {
		return nil, s.sessionError("269", "Some path parameters are invalid", itemField("path", "ids", cursedapi.Record{
			"error": "must be a comma-separated list of integers", "type": "string", "value": raw,
		}))
	}
	seen := make(map[int64]bool)
	ids := make([]int64, 0)
	for token := range strings.SplitSeq(raw, ",") {
		token = strings.TrimSpace(token)
		if token == "" || strings.IndexFunc(token, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
			return invalid()
		}
		id, err := strconv.ParseInt(token, 10, 64)
		if err != nil {
			return invalid()
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) > store.MaxSessionBulk {
		return nil, s.sessionError("132", fmt.Sprintf("At most %d ids per bulk request", store.MaxSessionBulk), itemField("path", "ids", cursedapi.Record{
			"error": "too many ids", "max_length": store.MaxSessionBulk, "actual_length": len(ids),
		}))
	}
	return ids, nil
}

func (s *server) sessionDeleteOptions(r *http.Request) (bool, error) {
	const maxBody = 1 << 20 // DELETE only needs a small JSON options envelope.
	if r.Body != nil {
		raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if len(raw) > maxBody {
			return false, s.sessionError("260", "Request body is too large", nil)
		}
		if err != nil {
			return false, s.sessionError("063", "Invalid JSON body", nil)
		}
		if len(bytes.Trim(raw, " \t\n\r\v\f")) != 0 {
			mediaType, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
			mediaType = strings.ToLower(strings.TrimSpace(mediaType))
			if mediaType != "application/json" {
				field := cursedapi.Record{"error": "must be application/json", "type": "string"}
				if mediaType != "" {
					field["value"] = mediaType
				}
				return false, s.sessionError("264", "Content-Type must be application/json", itemField("headers", "Content-Type", field))
			}
			var value any
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if !utf8.Valid(raw) || decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF {
				return false, s.sessionError("063", "Invalid JSON body", nil)
			}
			required := cursedapi.Record{"error": "is required", "required": true, "type": "object"}
			body, ok := value.(map[string]any)
			if !ok {
				return false, s.sessionError("269", "Request body must be an object", itemField("fields", "data", required))
			}
			switch v := body["data"].(type) {
			case nil:
				return false, s.sessionError("269", "Some fields are invalid", itemField("fields", "data", required))
			case map[string]any:
			default:
				return false, s.sessionError("269", "Some fields are invalid", itemField("fields", "data", itemTypeMismatch("object", v)))
			}
			switch opts := body["options"].(type) {
			case nil:
			case map[string]any:
				if v, exists := opts["partial_allowed"]; exists {
					if partial, ok := v.(bool); ok {
						return partial, nil
					}
					return false, s.sessionError("269", "Some fields are invalid", itemField("fields", "options", cursedapi.Record{
						"error": "nested validation failed", "nested": cursedapi.Record{"partial_allowed": itemTypeMismatch("bool", v)},
					}))
				}
			default:
				return false, s.sessionError("269", "Some fields are invalid", itemField("fields", "options", itemTypeMismatch("object", opts)))
			}
		}
	}
	// Starlette uses the last occurrence, preserves bare keys, and treats a
	// semicolon as ordinary query value text (Go's URL.Query drops it).
	var value string
	var found bool
	for pair := range strings.SplitSeq(r.URL.RawQuery, "&") {
		key, raw, _ := strings.Cut(pair, "=")
		if decoded, _ := url.QueryUnescape(key); decoded == "partial_allowed" {
			found = true
			if decoded, err := url.QueryUnescape(raw); err == nil {
				value = decoded
			} else {
				value = raw
			}
		}
	}
	if !found {
		return false, nil
	}
	switch strings.ToLower(value) {
	case "true", "1", "yes", "on":
		return true, nil
	case "false", "0", "no", "off":
		return false, nil
	default:
		return false, s.sessionError("066", "Invalid query parameters", itemField("query", "partial_allowed", cursedapi.Record{
			"error": "must be a boolean", "type": "bool", "value": value,
		}))
	}
}

func itemTypeMismatch(want string, value any) cursedapi.Record {
	var actual string
	switch v := value.(type) {
	case nil:
		actual = "null"
	case bool:
		actual = "bool"
	case json.Number:
		actual = "int"
		if strings.ContainsAny(string(v), ".eE") {
			actual = "float"
		}
	case string:
		actual = "string"
	case map[string]any:
		actual = "object"
	case []any:
		actual = "array"
	}
	return cursedapi.Record{"error": "type mismatch", "type": want, "actual_type": actual}
}

// The pinned API writer cannot combine a populated data object with a custom
// error object, as required for an all-failed partial deletion.
func (s *server) writeSessionItems(w http.ResponseWriter, r *http.Request, result cursedapi.Result, err error) {
	code := s.api.Profile.Code(result.Code)
	errorObject := cursedapi.Record{}
	if err != nil {
		var actionErr *cursedapi.Error
		if !errors.As(err, &actionErr) {
			s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
			return
		}
		code = s.api.Profile.Code(actionErr.Name)
		for key, value := range actionErr.Data {
			errorObject[key] = value
		}
		errorObject["error"] = actionErr.Detail
	}
	if result.Data == nil {
		result.Data = cursedapi.Record{}
	}
	meta := result.Metadata
	if meta == nil {
		meta = metadata(r, s.now())
	}
	body, marshalErr := json.Marshal(cursedapi.Record{
		"code": code.Number, "code_detail": code.Detail, "metadata": meta, "error": errorObject, "data": result.Data,
	})
	if marshalErr != nil {
		s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(code.HTTPStatus)
	_, _ = w.Write(body)
}
