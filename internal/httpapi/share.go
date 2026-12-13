package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/golang-jwt/jwt/v5"
	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type shareRepository interface {
	GetShares(context.Context, store.Principal, []int64) ([]store.Share, error)
	ListShares(context.Context, store.Principal, store.RuntimeQuery) ([]store.Share, int, error)
	CreateShares(context.Context, store.Principal, []store.NewShare, int64) ([]store.Share, error)
	RevokeShares(context.Context, store.Principal, []int64) error
}

func (s *server) serveShares(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(shareRepository)
	if !ok {
		return false
	}
	const base = "/v1/sharings"
	path, trailing := strings.CutSuffix(r.URL.Path, "/")
	var raw string
	var bulk bool
	if path != base {
		raw, ok = strings.CutPrefix(path, base+"/")
		if !ok || raw == "" {
			return false
		}
		raw, bulk = strings.CutPrefix(raw, "bulk/")
		if raw == "" || strings.ContainsRune(raw, '/') {
			return false
		}
	}
	switch r.Method {
	case http.MethodGet:
	case http.MethodPost:
		if raw != "" && (bulk || raw != "bulk") {
			return false
		}
		bulk = raw == "bulk"
	case http.MethodDelete:
		if raw == "" {
			return false
		}
	default:
		return false
	}
	if trailing {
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
	result, err := s.handleShare(r, repo, raw, bulk)
	s.writeShareResult(w, r, result, err)
	return true
}

func (s *server) handleShare(r *http.Request, repo shareRepository, raw string, bulk bool) (cursedapi.Result, error) {
	now := s.now()
	limit, capacity, refill := &s.shareReadLimit, 60., 1.
	if r.Method != http.MethodGet {
		limit, capacity, refill = &s.shareWriteLimit, 20., 20./60.
	}
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return cursedapi.Result{}, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	// JWTs are share credentials, never management credentials.
	bearer, err := s.extractBearer(r)
	if err != nil {
		return cursedapi.Result{}, err
	}
	if strings.ContainsRune(bearer, '.') {
		return cursedapi.Result{}, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	p, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return cursedapi.Result{}, err
	}
	if p.UserID <= 0 {
		return cursedapi.Result{}, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	if r.Method == http.MethodPost {
		return s.createShares(ctx, r, repo, p, bulk, now.Unix())
	}
	if raw == "" {
		return s.listShares(ctx, r, repo, p)
	}
	var partial bool
	if r.Method == http.MethodDelete {
		partial, err = s.sessionDeleteOptions(r)
		if err != nil {
			return cursedapi.Result{}, err
		}
	}
	var ids []int64
	if bulk {
		ids, err = s.parseBulkSessionIDs(raw) // Shares and sessions both cap bulk paths at 100 distinct IDs.
		if err != nil {
			return cursedapi.Result{}, err
		}
	} else {
		paths := object{}
		id := parseItemPathInt(paths, "id", raw)
		if len(paths) != 0 {
			return cursedapi.Result{}, s.sessionError("269", "Request validation failed", object{"path": paths})
		}
		ids = []int64{id}
	}
	if r.Method == http.MethodDelete {
		return s.revokeShares(ctx, repo, p, ids, bulk, partial)
	}
	rows, err := repo.GetShares(ctx, p, ids)
	if err != nil {
		return cursedapi.Result{}, s.shareError(err)
	}
	if len(rows) != len(ids) {
		return cursedapi.Result{}, s.shareError(store.ErrShareNotFound)
	}
	for i, row := range rows {
		if row.ID != ids[i] || !shareVisible(p, row) {
			return cursedapi.Result{}, s.shareError(store.ErrShareNotFound)
		}
	}
	if !bulk {
		return cursedapi.Result{Code: "SUCCESS", Data: object{"sharing": rows[0]}}, nil
	}
	return cursedapi.Result{Code: "SUCCESS", Data: object{"sharings": rows}}, nil
}

func shareVisible(p store.Principal, row store.Share) bool {
	return p.Role == "admin" || row.UID == p.UserID
}

var shareListColumns = []string{"id", "uid", "type", "device_type", "device_id", "added_at", "updated_at"}

func (s *server) listShares(ctx context.Context, r *http.Request, repo shareRepository, p store.Principal) (cursedapi.Result, error) {
	params, _ := url.ParseQuery(strings.ReplaceAll(r.URL.RawQuery, ";", "%3B"))
	q, err := parseRuntimeQuery(params, shareListColumns, shareListColumns)
	if err != nil {
		return cursedapi.Result{}, s.sessionError(err.Code, err.Message, object{"query": err.Query})
	}
	rows, total, dbErr := repo.ListShares(ctx, p, q.RuntimeQuery)
	var badInteger store.ShareSearchIntegerError
	if errors.As(dbErr, &badInteger) {
		return cursedapi.Result{}, s.sessionError("066", "Invalid query parameters", itemField("query", "search", object{
			"error": "must be an integer for this column", "type": "int", "value": badInteger.Value,
		}))
	}
	if dbErr != nil {
		return cursedapi.Result{}, s.shareError(dbErr)
	}
	for _, row := range rows {
		if !shareVisible(p, row) {
			return cursedapi.Result{}, s.sessionFailure("list sharings")
		}
	}
	code := "SUCCESS"
	if len(rows) == 0 {
		code, rows = "EMPTY_RESULT", []store.Share{}
	}
	return cursedapi.Result{Code: code, Data: object{"sharings": rows, "settings": q.Settings(total)}}, nil
}

type shareFailure struct {
	ID    int64  `json:"id"`
	Error object `json:"error"`
	code  string
}

type shareCreated struct {
	ID         int64   `json:"id"`
	Type       string  `json:"type"`
	DeviceType string  `json:"device_type"`
	DeviceID   int64   `json:"device_id"`
	Filename   *string `json:"filename"`
	Token      string  `json:"token"`
	ExpiresAt  int64   `json:"expires_at"`
}

func (s *server) createShares(ctx context.Context, r *http.Request, repo shareRepository, p store.Principal, bulk bool, now int64) (cursedapi.Result, error) {
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return cursedapi.Result{}, err
	}
	key := "sharing"
	if bulk {
		key = "sharings"
	}
	raw, exists := data[key]
	if !exists {
		if bulk {
			return cursedapi.Result{}, s.authFieldError(invalidFields, key, object{"error": "is required", "required": true, "type": "array"})
		}
		return cursedapi.Result{}, s.authFieldError(invalidFields, key, missingObject())
	}
	items := []any{raw}
	if bulk {
		var ok bool
		items, ok = raw.([]any)
		if !ok {
			return cursedapi.Result{}, s.authFieldError(invalidFields, key, typeError("array", raw))
		}
		if len(items) == 0 {
			return cursedapi.Result{}, s.sessionError("073", "The request body is empty", nil)
		}
		if len(items) > store.MaxShareBulk {
			return cursedapi.Result{}, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxShareBulk), itemField("fields", key, object{
				"error": "too many items", "type": "array", "max_length": store.MaxShareBulk, "actual_length": len(items),
			}))
		}
	}
	partial = partial && bulk
	valid := make([]store.NewShare, 0, len(items))
	indices := make([]int, 0, len(items))
	failures := make([]shareFailure, len(items))
	for i, raw := range items {
		props, ok := raw.(object)
		var fields, nested object
		var input store.NewShare
		if ok {
			input, fields = validateNewShare(props)
			if len(fields) != 0 {
				nested = object{"error": "nested validation failed", "nested": fields}
			}
		} else {
			nested = typeError("object", raw)
			fields = object{key: nested}
			if bulk {
				fields = object{"data": nested}
			}
		}
		if nested != nil {
			if partial {
				failures[i] = shareFailure{ID: int64(i), Error: object{"error": "Validation error", "fields": fields}, code: "269"}
				continue
			}
			if bulk {
				fields = object{key: object{"error": fmt.Sprintf("invalid item at index %d", i), "type": "array", "items": object{"index": i, "fields": nested}}}
			}
			return cursedapi.Result{}, s.sessionError("269", invalidFields, object{"fields": fields})
		}
		valid = append(valid, input)
		indices = append(indices, i)
	}

	created := make([]shareCreated, 0, len(valid))
	if len(valid) != 0 {
		method := s.shareSigningMethod()
		bounds, ok := s.shareTTLLimits().Resolve()
		if method == nil || !ok {
			return cursedapi.Result{}, s.sessionFailure("configure share signing")
		}
		for i := range valid {
			valid[i].TTLLimits = bounds
			if valid[i].TTL == 0 {
				valid[i].TTL = bounds.Min
			}
		}
		create := func(inputs []store.NewShare) error {
			rows, err := repo.CreateShares(ctx, p, inputs, now)
			if err != nil {
				return err
			}
			if len(rows) != len(inputs) {
				return errors.New("unexpected number of inserted shares")
			}
			for i, row := range rows {
				out, err := s.signShare(method, p.UserID, row, inputs[i], now)
				if err != nil {
					return err
				}
				created = append(created, out)
			}
			return nil
		}
		if !partial {
			if err := create(valid); err != nil {
				return cursedapi.Result{}, s.shareError(err)
			}
		} else {
			for i := range valid {
				if err := create(valid[i : i+1]); err != nil {
					mapped := s.shareDomainError(err)
					if mapped == nil {
						return cursedapi.Result{}, s.shareError(err)
					}
					index := indices[i]
					failures[index] = shareFailure{ID: int64(index), Error: object{"error": mapped.detail}, code: mapped.code}
				}
			}
		}
	}
	if !bulk {
		return cursedapi.Result{Code: "CREATED", Data: object{key: created[0]}}, nil
	}
	failed := make([]shareFailure, 0)
	for _, f := range failures {
		if f.code != "" {
			failed = append(failed, f)
		}
	}
	return s.shareBulkResult("CREATED", "PARTIALLY_CREATED", created, len(created), failed)
}

func validateNewShare(in object) (store.NewShare, object) {
	var out store.NewShare
	fields := object{}
	for _, field := range []string{"type", "device_type", "device_id"} {
		if _, ok := in[field]; !ok {
			fields[field] = object{"error": "is required", "required": true}
		}
	}
	for field, v := range in {
		switch field {
		case "type", "device_type":
			text, _ := v.(string)
			if field == "type" {
				if text != "record" && text != "stream" && text != "device_use" {
					fields[field] = userPatchEnum("record', 'stream' or 'device_use")
				} else {
					out.Type = text
				}
			} else if text != "cams" && text != "switches" {
				fields[field] = userPatchEnum("cams' or 'switches")
			} else {
				out.DeviceType = text
			}
		case "device_id", "ttl_seconds":
			if field == "ttl_seconds" && v == nil {
				continue
			}
			number, ok := v.(json.Number)
			n, err := number.Int64()
			if !ok || err != nil {
				fields[field] = typeError("int", v)
			} else if field == "device_id" {
				out.DeviceID = n
			} else if n < 1 || n > store.ShareTTLCeiling {
				fields[field] = object{"error": "out of range", "type": "int", "min": 1, "max": store.ShareTTLCeiling}
			} else {
				out.TTL = n
			}
		case "filename":
			if v == nil {
				continue
			}
			name, ok := v.(string)
			if !ok {
				fields[field] = typeError("string", v)
			} else if n := utf8.RuneCountInString(name); n > 255 {
				fields[field] = object{"error": "too long", "type": "string", "max_length": 255, "actual_length": n}
			} else {
				out.Filename = &name
			}
		default:
			fields[field] = object{"error": "unknown field", "unknown": true}
		}
	}
	if len(fields) == 0 {
		if out.Type == "record" && (out.Filename == nil || *out.Filename == "") {
			fields["data"] = object{"error": "Value error, Для type=record требуется filename"}
		} else if out.Type != "record" && out.Filename != nil {
			fields["data"] = object{"error": "Value error, filename допустим только для type=record"}
		}
	}
	return out, fields
}

func (s *server) shareTTLLimits() store.ShareTTLLimits {
	return store.ShareTTLLimits{Min: s.authConfig.ShareMinTTL, Max: s.authConfig.ShareMaxTTL}
}

func (s *server) shareSigningMethod() *jwt.SigningMethodHMAC {
	if strings.TrimSpace(s.authConfig.ShareSecret) == "" {
		return nil
	}
	switch s.authConfig.algorithm() {
	case "HS256":
		return jwt.SigningMethodHS256
	case "HS384":
		return jwt.SigningMethodHS384
	case "HS512":
		return jwt.SigningMethodHS512
	default:
		return nil
	}
}

func (s *server) signShare(method *jwt.SigningMethodHMAC, uid int64, row store.Share, input store.NewShare, now int64) (shareCreated, error) {
	filenameMatches := row.Filename == nil && input.Filename == nil || row.Filename != nil && input.Filename != nil && *row.Filename == *input.Filename
	scopeValid := row.DeviceType == "cams" && (row.Type == "stream" && row.Filename == nil || row.Type == "record" && row.Filename != nil && *row.Filename != "") ||
		row.DeviceType == "switches" && row.Type == "device_use" && row.Filename == nil
	bounds, valid := s.shareTTLLimits().Resolve()
	if row.ID <= 0 || row.UID != uid || row.DeviceID <= 0 || row.DeviceID != input.DeviceID || row.Type != input.Type || row.DeviceType != input.DeviceType || !filenameMatches || !scopeValid ||
		!valid || input.TTL < bounds.Min || input.TTL > bounds.Max {
		return shareCreated{}, errors.New("unexpected inserted share scope")
	}
	// No wildcard, role, access-session ID or connection scope is encoded.
	var filename any
	if row.Filename != nil {
		filename = *row.Filename
	}
	expires := now + input.TTL
	token, err := jwt.NewWithClaims(method, jwt.MapClaims{
		"sha_id": row.ID, "user_id": row.UID, "type": row.Type,
		"device_type": row.DeviceType, "device_id": row.DeviceID, "filename": filename,
		"iat": now, "exp": expires,
	}).SignedString([]byte(s.authConfig.ShareSecret))
	if err != nil {
		return shareCreated{}, err
	}
	return shareCreated{ID: row.ID, Type: row.Type, DeviceType: row.DeviceType, DeviceID: row.DeviceID, Filename: row.Filename, Token: token, ExpiresAt: expires}, nil
}

func (s *server) revokeShares(ctx context.Context, repo shareRepository, p store.Principal, ids []int64, bulk, partial bool) (cursedapi.Result, error) {
	if !bulk || !partial {
		if err := repo.RevokeShares(ctx, p, ids); err != nil {
			return cursedapi.Result{}, s.shareError(err)
		}
		if !bulk {
			return cursedapi.Result{Code: "DELETED", Data: object{"sharing": object{"id": ids[0]}}}, nil
		}
		succeeded := make([]object, 0, len(ids))
		for _, id := range ids {
			succeeded = append(succeeded, object{"id": id})
		}
		return s.shareBulkResult("DELETED", "PARTIALLY_DELETED", succeeded, len(succeeded), nil)
	}
	succeeded := make([]object, 0, len(ids))
	failed := make([]shareFailure, 0)
	for _, id := range ids {
		if err := repo.RevokeShares(ctx, p, []int64{id}); err != nil {
			if !errors.Is(err, store.ErrShareNotFound) {
				return cursedapi.Result{}, s.shareError(err)
			}
			mapped := s.shareDomainError(err)
			failed = append(failed, shareFailure{ID: id, Error: object{"error": mapped.detail}, code: mapped.code})
		} else {
			succeeded = append(succeeded, object{"id": id})
		}
	}
	return s.shareBulkResult("DELETED", "PARTIALLY_DELETED", succeeded, len(succeeded), failed)
}

func (s *server) shareBulkResult(full, partial string, succeeded any, count int, failed []shareFailure) (cursedapi.Result, error) {
	if len(failed) == 0 {
		return cursedapi.Result{Code: full, Data: object{"sharings": succeeded}}, nil
	}
	result := cursedapi.Result{Code: partial, Data: object{"sharings": object{"succeeded": succeeded, "failed": failed}}}
	if count != 0 {
		return result, nil
	}
	code := failed[0].code
	for _, item := range failed[1:] {
		if code != item.code {
			code = "269"
			break
		}
	}
	return result, s.shareFailureError(code, failed[0].Error["error"].(string))
}

type shareRouteError struct{ code, detail string }

func (e *shareRouteError) Error() string { return e.detail }

func (s *server) shareDomainError(err error) *shareRouteError {
	switch {
	case errors.Is(err, store.ErrShareNotFound):
		return &shareRouteError{"215", "Ссылка не найдена"}
	case errors.Is(err, store.ErrShareDeviceNotFound):
		return &shareRouteError{"215", "Устройство не найдено"}
	case errors.Is(err, store.ErrShareDeviceForbidden):
		return &shareRouteError{"189", "Создавать ссылки может только владелец или admin"}
	case errors.Is(err, store.ErrShareInvalidScope):
		return &shareRouteError{"392", "Недопустимый тип ссылки для устройства"}
	case errors.Is(err, store.ErrShareCloudRecording):
		return &shareRouteError{"392", "Локальные записи недоступны для облачной камеры"}
	case errors.Is(err, store.ErrShareInvalidTTL):
		bounds, _ := s.shareTTLLimits().Resolve()
		return &shareRouteError{"392", fmt.Sprintf("ttl_seconds должен быть в диапазоне [%d, %d]", bounds.Min, bounds.Max)}
	case errors.Is(err, store.ErrShareRecordingNotConfigured):
		return &shareRouteError{"389", "Запись не настроена для этой камеры"}
	case errors.Is(err, store.ErrShareRecordingNotFound):
		return &shareRouteError{"215", "Recording not found"}
	default:
		return nil
	}
}

func (s *server) shareError(err error) error {
	if mapped := s.shareDomainError(err); mapped != nil {
		return s.shareFailureError(mapped.code, mapped.detail)
	}
	return s.sessionFailure("manage sharings")
}

func (s *server) shareFailureError(code, detail string) error {
	if code == "389" || code == "392" {
		return &shareRouteError{code, detail}
	}
	return s.sessionError(code, detail, nil)
}

func (s *server) writeShareResult(w http.ResponseWriter, r *http.Request, result cursedapi.Result, err error) {
	var failure *shareRouteError
	if !errors.As(err, &failure) {
		s.writeSessionItems(w, r, result, err)
		return
	}
	// These service codes are outside the base cursedapi catalog.
	status, codeDetail := http.StatusBadRequest, "The share link is invalid."
	if failure.code == "389" {
		status, codeDetail = http.StatusConflict, "Recording is not configured for this camera."
	}
	if result.Data == nil {
		result.Data = object{}
	}
	body, err := json.Marshal(object{"code": failure.code, "code_detail": codeDetail, "error": object{"error": failure.detail}, "metadata": metadata(r, s.now()), "data": result.Data})
	if err != nil {
		s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
