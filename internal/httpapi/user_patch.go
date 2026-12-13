package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type userPatchRepository interface {
	PatchUserProfiles(context.Context, store.Principal, []store.UserPatch, bool, time.Time) ([]store.UserPatchResult, error)
}

func (s *server) serveUserPatch(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(userPatchRepository)
	if !ok || r.Method != http.MethodPatch {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/users/")
	if !ok {
		return false
	}
	canonical := strings.TrimSuffix(path, "/")
	// /v1/users/bulk/ redirects to /v1/users/bulk, which matches /{id}.
	ids, bulk := strings.CutPrefix(canonical, "bulk/")
	if ids == "" || strings.ContainsRune(ids, '/') {
		return false
	}
	if canonical != path {
		target := *r.URL
		target.Path = strings.TrimSuffix(target.Path, "/")
		target.RawPath = strings.TrimSuffix(target.RawPath, "/")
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
	result, warnings, err := s.patchUsers(r, repo, ids, bulk)
	s.writeUserMutation(w, r, result, err, warnings)
	return true
}

func (s *server) patchUsers(r *http.Request, repo userPatchRepository, rawIDs string, bulk bool) (result cursedapi.Result, warnings []string, err error) {
	now := s.now()
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.userWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, nil, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	authCtx, cancelAuth := context.WithTimeout(r.Context(), 15*time.Second)
	p, err := s.authenticateSession(authCtx, r, now)
	cancelAuth()
	if err != nil {
		return result, nil, err
	}
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, nil, err
	}
	var ids []int64
	var patches []store.UserPatch
	var invalid []object
	if bulk {
		arr, err := s.userPatchArray(data)
		if err != nil {
			return result, nil, err
		}
		patches = make([]store.UserPatch, len(arr))
		invalid = make([]object, len(arr))
		for i, raw := range arr {
			item, ok := raw.(object)
			var details object
			if ok {
				patches[i], details = validateUserPatch(item)
			} else {
				details = typeError("object", raw)
				addAuthSafeValue(details, raw)
			}
			if len(details) == 0 {
				continue
			}
			if !partial {
				if root, _ := details["data"].(object); ok && len(details) == 1 && strings.HasPrefix(fmt.Sprint(root["error"]), "Value error,") {
					details = root // Pydantic's model-level error is directly on the item.
				} else if ok {
					details = object{"error": "nested validation failed", "nested": details}
				}
				return result, nil, s.authFieldError(invalidFields, "users", object{
					"error": fmt.Sprintf("invalid item at index %d", i), "type": "array",
					"items": object{"index": i, "fields": details},
				})
			}
			if !ok {
				details = object{"data": details}
			}
			invalid[i] = object{"error": "Validation error", "fields": details}
		}
		ids, err = s.parseBulkSessionIDs(rawIDs)
		if err != nil {
			return result, nil, err
		}
		if len(ids) != len(arr) {
			field := object{"error": "length mismatch", "expected_length": len(ids), "actual_length": len(arr)}
			return result, nil, s.sessionError("269", "Количество объектов users должно совпадать с количеством ids", object{
				"path": object{"ids": field, "users": field},
			})
		}
	} else {
		raw, present := data["user"]
		if !present {
			return result, nil, s.authFieldError(invalidFields, "user", missingObject())
		}
		item, ok := raw.(object)
		if !ok {
			return result, nil, s.authFieldError(invalidFields, "user", typeError("object", raw))
		}
		patch, fields := validateUserPatch(item)
		if len(fields) != 0 {
			return result, nil, s.sessionError("269", invalidFields, object{"fields": fields})
		}
		path := cursedapi.Record{}
		ids = []int64{parseItemPathInt(path, "id", rawIDs)}
		if len(path) != 0 {
			return result, nil, s.sessionError("269", "Request validation failed", object{"path": path})
		}
		patches = []store.UserPatch{patch}
		invalid = make([]object, 1)
		partial = false
	}

	valid := make([]store.UserPatch, 0, len(patches))
	for i, patch := range patches {
		if invalid[i] == nil {
			patch.ID = ids[i]
			valid = append(valid, patch)
		}
	}
	var applied []store.UserPatchResult
	if len(valid) != 0 {
		if p.UserID <= 0 || !bulk && p.Role != "admin" && p.UserID != valid[0].ID {
			return result, nil, s.userPatchFailure(store.ErrForbidden, valid[0])
		}
		timeout := 15 * time.Second
		if bulk {
			timeout = 90 * time.Second // A bulk request can include up to 100 Argon2 hashes.
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		applied, err = repo.PatchUserProfiles(ctx, p, valid, partial, s.now())
	}
	for _, v := range applied {
		if len(v.Ignored) != 0 {
			warnings = append(warnings, "Fields ignored (admin only): "+strings.Join(v.Ignored, ", "))
		}
	}
	if err != nil {
		return result, warnings, s.userPatchFailure(err, store.UserPatch{})
	}
	succeeded := make([]store.UserProfile, 0, len(applied))
	failed := make([]object, 0)
	var commonCause string
	j := 0
	for i, id := range ids {
		failure, cause := invalid[i], "269"
		if failure == nil {
			if j >= len(applied) {
				return result, warnings, s.userPatchFailure(errors.New("incomplete patch results"), store.UserPatch{})
			}
			item, patch := applied[j], valid[j]
			j++
			if item.Err == nil {
				if !bulk {
					code := "NOT_CHANGED"
					if item.Changed {
						code = "EDITED"
					}
					return cursedapi.Result{Code: code, Data: object{"user": item.Profile}}, warnings, nil
				}
				succeeded = append(succeeded, item.Profile)
				continue
			}
			err := s.userPatchFailure(item.Err, patch)
			if !partial {
				return result, warnings, err
			}
			actionErr := err.(*cursedapi.Error)
			cause = s.api.Profile.Code(actionErr.Name).Number
			failure = userMutationErrorObject(actionErr)
		}
		if len(failed) == 0 {
			commonCause = cause
		} else if commonCause != cause {
			commonCause = "269"
		}
		failed = append(failed, object{"id": id, "error": failure})
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "EDITED", Data: object{"users": succeeded}}, warnings, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_EDITED", Data: object{"users": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, warnings, s.sessionError(commonCause, failed[0]["error"].(object)["error"].(string), nil)
	}
	return result, warnings, nil
}

func (s *server) userPatchFailure(err error, patch store.UserPatch) error {
	switch {
	case errors.Is(err, store.ErrForbidden):
		return s.sessionError("189", "Нет доступа к этому пользователю", nil)
	case errors.Is(err, store.ErrUserNotFound):
		return s.sessionError("215", "Пользователь не найден", itemField("path", "id", cursedapi.Record{
			"error": "object not found", "type": "int", "value": patch.ID,
		}))
	case errors.Is(err, store.ErrEmailTaken):
		field := cursedapi.Record{"error": "already taken", "type": "string"}
		if patch.Email != nil {
			field["value"] = *patch.Email
		}
		return s.sessionError("115", "Email уже занят", itemField("fields", "email", field))
	default:
		slog.Error("user patch database operation failed")
		return s.sessionError("332", "Internal server error", nil)
	}
}

func (s *server) userWriteEnvelope(r *http.Request) (object, bool, error) {
	const maxBody = 1 << 20
	var raw []byte
	var err error
	if r.Body != nil {
		raw, err = io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	}
	if len(raw) > maxBody {
		return nil, false, s.sessionError("260", "Request body is too large", nil)
	}
	if err != nil {
		return nil, false, s.sessionError("063", "Invalid JSON body", nil)
	}
	if len(bytes.Trim(raw, " \t\n\r\v\f")) == 0 {
		return nil, false, s.sessionError("073", "The request body is empty", nil)
	}
	mediaType, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	if mediaType != "application/json" {
		field := cursedapi.Record{"error": "must be application/json", "type": "string"}
		if mediaType != "" {
			field["value"] = mediaType
		}
		return nil, false, s.sessionError("264", "Content-Type must be application/json", itemField("headers", "Content-Type", field))
	}
	var value any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !utf8.Valid(raw) || d.Decode(&value) != nil || d.Decode(new(any)) != io.EOF {
		return nil, false, s.sessionError("063", "Invalid JSON body", nil)
	}
	body, ok := value.(object)
	if !ok {
		return nil, false, s.authFieldError("Request body must be an object", "data", missingObject())
	}
	if body["data"] == nil {
		return nil, false, s.authFieldError(invalidFields, "data", missingObject())
	}
	data, ok := body["data"].(object)
	if !ok {
		return nil, false, s.authFieldError(invalidFields, "data", typeError("object", body["data"]))
	}
	switch opts := body["options"].(type) {
	case nil:
	case object:
		if v, present := opts["partial_allowed"]; present {
			if partial, ok := v.(bool); ok {
				return data, partial, nil
			}
			return nil, false, s.authFieldError(invalidFields, "options", object{
				"error": "nested validation failed", "nested": object{"partial_allowed": typeError("bool", v)},
			})
		}
	default:
		return nil, false, s.authFieldError(invalidFields, "options", typeError("object", opts))
	}
	var v string
	var found bool
	for pair := range strings.SplitSeq(r.URL.RawQuery, "&") {
		key, raw, _ := strings.Cut(pair, "=")
		if key, _ := url.QueryUnescape(key); key == "partial_allowed" {
			found = true
			if v, err = url.QueryUnescape(raw); err != nil {
				v = raw
			}
		}
	}
	switch strings.ToLower(v) {
	case "true", "1", "yes", "on":
		return data, true, nil
	case "false", "0", "no", "off":
		return data, false, nil
	}
	if !found {
		return data, false, nil
	}
	return nil, false, s.sessionError("066", "Invalid query parameters", itemField("query", "partial_allowed", cursedapi.Record{
		"error": "must be a boolean", "type": "bool", "value": v,
	}))
}

func (s *server) userPatchArray(data object) ([]any, error) {
	const key = "users"
	v, present := data[key]
	if !present {
		return nil, s.authFieldError(invalidFields, key, object{"error": "is required", "required": true, "type": "array"})
	}
	arr, ok := v.([]any)
	if !ok {
		return nil, s.authFieldError(invalidFields, key, typeError("array", v))
	}
	if len(arr) == 0 {
		return nil, s.sessionError("073", "The request body is empty", nil)
	}
	const max = store.MaxSessionBulk
	if len(arr) > max {
		return nil, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", max), itemField("fields", key, cursedapi.Record{
			"error": "too many items", "type": "array", "max_length": max, "actual_length": len(arr),
		}))
	}
	return arr, nil
}

func validateUserPatch(input object) (patch store.UserPatch, fields object) {
	fields = make(object)
	for key, value := range input {
		var field object
		switch key {
		case "name", "surname", "email", "password", "role", "motion_detection_allowed", "local_connections_allowed":
			if value == nil {
				field = object{"error": "Value error, null is not allowed for this field"}
				if key != "password" {
					field["value"] = nil
				}
				fields[key] = field
				continue
			}
		}
		switch key {
		case "name":
			patch.Name, field = userPatchString(value, 64)
		case "surname":
			patch.Surname, field = userPatchString(value, 64)
		case "email":
			if text, ok := value.(string); !ok {
				field = typeError("string", value)
			} else if email, ok := normalizeUserPatchEmail(text); ok {
				patch.Email = &email
			} else {
				field = object{"error": "invalid format", "type": "string", "format": "email"}
			}
		case "password":
			patch.Password, field = userPatchString(value, 128)
		case "role":
			if v, ok := value.(string); ok && (v == "admin" || v == "user") {
				patch.Role = &v
			} else {
				field = userPatchEnum("admin' or 'user")
			}
		case "allow_record":
			patch.AllowRecordSet = true
			patch.AllowRecord, field = userPatchFlag(value)
		case "allow_tuya_local":
			patch.AllowTuyaLocalSet = true
			patch.AllowTuyaLocal, field = userPatchFlag(value)
		case "motion_detection_allowed":
			patch.MotionDetectionAllowed, field = userPatchFlag(value)
		case "local_connections_allowed":
			if v, ok := value.(bool); ok {
				patch.LocalConnectionsAllowed = &v
			} else {
				field = typeError("bool", value)
			}
		case "push":
			patch.PushSet = true
			if v, ok := value.(string); ok && v == "telegram" {
				patch.Push = &v
			} else if value != nil {
				field = userPatchEnum("telegram")
			}
		case "push_metadata":
			patch.PushMetadata, field = validateUserPushMetadata(value)
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
		if field != nil {
			if key != "password" {
				addAuthSafeValue(field, value)
			}
			fields[key] = field
		}
	}
	if len(fields) == 0 {
		if patch.Push != nil && (patch.PushMetadata == nil || patch.PushMetadata.Telegram == nil) {
			fields["data"] = object{"error": "Value error, Для push=telegram требуется push_metadata.telegram"}
		} else if patch.Push == nil && patch.PushMetadata != nil {
			fields["data"] = object{"error": "Value error, push_metadata задан без push"}
		}
	}
	return patch, fields
}

func userPatchEnum(value string) object {
	return object{"error": "invalid enum value", "enum": []string{value}}
}

func userPatchString(value any, max int) (*string, object) {
	str, ok := value.(string)
	if !ok {
		return nil, typeError("string", value)
	}
	n := utf8.RuneCountInString(str)
	if n == 0 {
		return nil, object{"error": "too short", "type": "string", "min_length": 1, "actual_length": n}
	}
	if n > max {
		return nil, object{"error": "too long", "type": "string", "max_length": max, "actual_length": n}
	}
	return &str, nil
}

func userPatchFlag(value any) (*int64, object) {
	var n int64
	switch v := value.(type) {
	case nil:
		return nil, nil
	case bool:
		if v {
			n = 1
		}
	case json.Number:
		if f, err := v.Float64(); err != nil || f != 0 && f != 1 {
			return nil, userPatchEnum("0 or 1")
		} else {
			n = int64(f)
		}
	default:
		return nil, userPatchEnum("0 or 1")
	}
	return &n, nil
}

func validateUserPushMetadata(value any) (*store.UserPushMetadata, object) {
	if value == nil {
		return nil, nil
	}
	props, ok := value.(object)
	if !ok {
		return nil, typeError("object", value)
	}
	fields := object{}
	out := &store.UserPushMetadata{}
	for key, raw := range props {
		if key != "telegram" {
			fields[key] = object{"error": "unknown field", "unknown": true}
			continue
		}
		if raw == nil {
			continue
		}
		if tg, ok := raw.(object); ok {
			parsed, err := validateUserTelegram(tg)
			out.Telegram = parsed
			if err != nil {
				fields[key] = err
			}
		} else {
			fields[key] = typeError("object", raw)
			addAuthSafeValue(fields[key].(object), raw)
		}
	}
	if len(fields) != 0 {
		return nil, object{"error": "nested validation failed", "nested": fields}
	}
	return out, nil
}

func validateUserTelegram(props object) (*store.UserTelegramPush, object) {
	out := &store.UserTelegramPush{}
	fields := object{}
	for _, key := range []string{"bot_token", "telegram_id"} {
		value, present := props[key]
		if !present {
			fields[key] = object{"error": "is required", "required": true}
			continue
		}
		if key == "bot_token" {
			// Unlike the Python error serializer, never reflect a bot token.
			token, err := userPatchString(value, 255)
			if err != nil {
				fields[key] = err
			} else {
				out.BotToken = *token
			}
		} else {
			id, err := userTelegramID(value)
			if err != nil {
				addAuthSafeValue(err, value)
				fields[key] = err
			} else {
				out.TelegramID = id
			}
		}
	}
	for key := range props {
		if key != "bot_token" && key != "telegram_id" {
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	if len(fields) != 0 {
		return nil, object{"error": "nested validation failed", "nested": fields}
	}
	return out, nil
}

func userTelegramID(value any) (int64, object) {
	var integer string
	var id int64
	switch v := value.(type) {
	case bool:
		if v {
			id = 1
		}
	case string:
		str := strings.TrimSpace(v)
		if !sessionItemPathInt.MatchString(str) {
			return 0, object{"error": "Input should be a valid integer, unable to parse string as an integer", "type": "int", "actual_type": "string"}
		}
		integer, _, _ = strings.Cut(strings.ReplaceAll(str, "_", ""), ".")
	case json.Number:
		if !strings.ContainsAny(v.String(), ".eE") {
			integer = v.String()
		} else {
			f, err := v.Float64()
			if err != nil || f >= 1<<63 || f < -(1<<63) {
				return 0, object{"error": "Unable to parse input string as an integer, exceeded maximum size", "type": "int"}
			}
			if math.Trunc(f) != f {
				return 0, object{"error": "Input should be a valid integer, got a number with a fractional part", "type": "int"}
			}
			id = int64(f)
		}
	default:
		return 0, typeError("int", v)
	}
	if integer != "" {
		var err error
		id, err = strconv.ParseInt(integer, 10, 64)
		if err != nil && !strings.HasPrefix(integer, "-") {
			return 0, object{"error": "out of range", "max": int64(math.MaxInt64)}
		}
	}
	if id <= 0 {
		return 0, object{"error": "out of range", "min": 1}
	}
	return id, nil
}

var userPatchDisplayEmail = regexp.MustCompile(`^\s*(?:(?:[\p{L}\p{N}\w.!#$%&'*/+=?^{}|~` + "`" + `-]+\s+)*[\p{L}\p{N}\w.!#$%&'*/+=?^{}|~` + "`" + `-]+|"[^"]+")?\s*<(.+)>\s*$`)

func normalizeUserPatchEmail(raw string) (string, bool) {
	if strings.ContainsAny(raw, "\r\n") || utf8.RuneCountInString(raw) > 2048 {
		return "", false
	}
	// EmailStr accepts display names, but not RFC 5322 comments or IP literals.
	addr := strings.TrimSpace(raw)
	if m := userPatchDisplayEmail.FindStringSubmatch(addr); m != nil {
		addr = strings.TrimSpace(m[1])
	}
	if strings.ContainsAny(addr, "()<>\"") || len(addr) > 254 {
		return "", false
	}
	email, ok := normalizeEmail(addr)
	if !ok {
		return "", false
	}
	local, domain, _ := strings.Cut(email, "@")
	if utf8.RuneCountInString(local) > 64 || strings.HasPrefix(local, ".") || strings.HasSuffix(local, ".") || strings.Contains(local, "..") {
		return "", false
	}
	var tld string
	for label := range strings.SplitSeq(domain, ".") {
		if len(label) == 0 || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") || strings.ContainsFunc(label, func(r rune) bool {
			return r != '-' && !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r)
		}) {
			return "", false
		}
		tld = label
	}
	switch tld {
	case "arpa", "invalid", "local", "localhost", "onion", "test":
		return "", false
	}
	last, _ := utf8.DecodeLastRuneInString(tld)
	return email, strings.HasPrefix(tld, "xn--") || unicode.IsLetter(last)
}

func userMutationErrorObject(err *cursedapi.Error) object {
	out := object{"error": err.Detail}
	for key, value := range err.Data {
		out[key] = value
	}
	return out
}

func (s *server) writeUserMutation(w http.ResponseWriter, r *http.Request, result cursedapi.Result, err error, warnings []string) {
	if len(warnings) == 0 {
		s.writeSessionItems(w, r, result, err)
		return
	}
	code := s.api.Profile.Code(result.Code)
	errorObject := object{}
	if err != nil {
		var actionErr *cursedapi.Error
		if !errors.As(err, &actionErr) {
			s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
			return
		}
		code = s.api.Profile.Code(actionErr.Name)
		errorObject = userMutationErrorObject(actionErr)
	}
	if result.Data == nil {
		result.Data = object{}
	}
	meta := metadata(r, s.now())
	meta["warnings"] = warnings
	body, err := json.Marshal(object{
		"code": code.Number, "code_detail": code.Detail, "metadata": meta, "error": errorObject, "data": result.Data,
	})
	if err != nil {
		s.writeError(w, r, s.api.Profile.ByNumber("332"), "Internal server error")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(code.HTTPStatus)
	_, _ = w.Write(body)
}
