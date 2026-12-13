package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type userCreateRepository interface {
	CreateUsers(context.Context, store.Principal, []store.NewUser, bool, time.Time) ([]store.UserCreateResult, error)
}

func (s *server) serveUserCreate(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(userCreateRepository)
	if !ok || r.Method != http.MethodPost {
		return false
	}
	path := strings.TrimRight(r.URL.Path, "/")
	if path != "/v1/users" && path != "/v1/users/bulk" {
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
	result, err := s.createUsers(r, repo, path == "/v1/users/bulk")
	s.writeUserMutation(w, r, result, err, nil)
	return true
}

func (s *server) createUsers(r *http.Request, repo userCreateRepository, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.userWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	p, err := s.authenticateSession(ctx, r, now)
	cancel()
	if err != nil {
		return result, err
	}
	if p.UserID <= 0 || p.Role != "admin" {
		return result, s.userCreateForbidden()
	}
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}

	var rawItems []any
	if bulk {
		v, exists := data["users"]
		if !exists {
			return result, s.authFieldError(invalidFields, "users", object{"error": "is required", "required": true, "type": "array"})
		}
		var ok bool
		rawItems, ok = v.([]any)
		if !ok {
			return result, s.authFieldError(invalidFields, "users", typeError("array", v))
		}
		if len(rawItems) == 0 {
			return result, s.sessionError("073", "The request body is empty", nil)
		}
		if len(rawItems) > store.MaxUserCreateBulk {
			return result, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxUserCreateBulk), itemField("fields", "users", object{
				"error": "too many items", "type": "array", "max_length": store.MaxUserCreateBulk, "actual_length": len(rawItems),
			}))
		}
	} else {
		partial = false // Single creation validates but does not use this option.
		v, exists := data["user"]
		if !exists {
			return result, s.authFieldError(invalidFields, "user", missingObject())
		}
		if _, ok := v.(object); !ok {
			return result, s.authFieldError(invalidFields, "user", typeError("object", v))
		}
		rawItems = []any{v}
	}

	valid := make([]store.NewUser, 0, len(rawItems))
	indices := make([]int, 0, len(rawItems))
	failed := make([]userCreateFailure, 0)
	for i, raw := range rawItems {
		props, isObject := raw.(object)
		var input store.NewUser
		var fields, itemError object
		if isObject {
			input, fields = validateNewUser(props)
			if len(fields) != 0 {
				itemError = object{"error": "nested validation failed", "nested": fields}
			}
		} else {
			itemError = typeError("object", raw)
			addAuthSafeValue(itemError, raw)
			fields = object{"data": itemError}
		}
		if itemError != nil {
			if partial {
				failed = append(failed, userCreateFailure{i, object{"error": "Validation error", "fields": fields}})
				continue
			}
			if bulk {
				fields = object{"users": object{
					"error": fmt.Sprintf("invalid item at index %d", i), "type": "array",
					"items": object{"index": i, "fields": itemError},
				}}
			}
			return result, s.sessionError("269", invalidFields, object{"fields": fields})
		}
		valid = append(valid, input)
		indices = append(indices, i)
	}

	succeeded := make([]store.UserProfile, 0, len(valid))
	if len(valid) != 0 {
		// Allow for up to 100 Argon2 hashes, in addition to database work.
		ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
		defer cancel()
		rows, err := repo.CreateUsers(ctx, p, valid, partial, now)
		if errors.Is(err, store.ErrForbidden) {
			return result, s.userCreateForbidden()
		}
		var conflict *store.UserEmailConflict
		if errors.As(err, &conflict) {
			return result, s.sessionError("115", emailTakenMessage, object{"fields": userEmailTakenFields(conflict.Email)})
		}
		if err != nil || len(rows) != len(valid) {
			slog.Error("user creation database operation failed")
			return result, s.sessionError("332", "Internal server error", nil)
		}
		for i, row := range rows {
			if row.Err != nil {
				fields := userEmailTakenFields(row.Err.Email)
				if !partial {
					return result, s.sessionError("115", emailTakenMessage, object{"fields": fields})
				}
				failed = append(failed, userCreateFailure{indices[i], object{"error": emailTakenMessage, "fields": fields}})
			} else {
				succeeded = append(succeeded, row.User)
			}
		}
	}
	if !bulk {
		return cursedapi.Result{Code: "CREATED", Data: object{"user": succeeded[0]}}, nil
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "CREATED", Data: object{"users": succeeded}}, nil
	}
	slices.SortFunc(failed, func(a, b userCreateFailure) int { return a.ID - b.ID })
	result = cursedapi.Result{Code: "PARTIALLY_CREATED", Data: object{"users": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		// The Python route passes an error object, not its cause code, to
		// failed_item; every all-failed result therefore uses 269.
		return result, s.sessionError("269", failed[0].Error["error"].(string), nil)
	}
	return result, nil
}

type userCreateFailure struct {
	ID    int    `json:"id"`
	Error object `json:"error"`
}

const emailTakenMessage = "Email уже занят"

func userEmailTakenFields(email string) object {
	return object{"email": object{"error": "already taken", "type": "string", "value": email}}
}

func (s *server) userCreateForbidden() error {
	return s.sessionError("186", "Недостаточно роли для эндпоинта", nil)
}

func validateNewUser(props object) (store.NewUser, object) {
	input := store.NewUser{}
	fields := object{}
	for _, spec := range []struct {
		name string
		out  *string
		max  int
	}{
		{"name", &input.Name, 64}, {"surname", &input.Surname, 64},
		{"email", &input.Email, 255}, {"password", &input.Password, 128},
	} {
		value, exists := props[spec.name]
		if !exists {
			fields[spec.name] = object{"error": "is required", "required": true}
			continue
		}
		text, ok := value.(string)
		var field object
		size := utf8.RuneCountInString(text)
		switch {
		case !ok:
			field = typeError("string", value)
		case spec.name == "email":
			text, ok = normalizeUserPatchEmail(text)
			if !ok {
				field = object{"error": "invalid format", "type": "string", "format": "email"}
			}
		case size > spec.max:
			field = object{"error": "too long", "type": "string", "max_length": spec.max, "actual_length": size}
		case size == 0:
			field = object{"error": "too short", "type": "string", "min_length": 1, "actual_length": 0}
		}
		if field != nil {
			if spec.name != "password" {
				addAuthSafeValue(field, value)
			}
			fields[spec.name] = field
		} else {
			*spec.out = text
		}
	}
	for key, value := range props {
		switch key {
		case "name", "surname", "email", "password":
		case "role":
			if value == nil {
				continue
			}
			if role, ok := value.(string); ok && (role == "admin" || role == "user") {
				input.Role = role
			} else {
				field := userPatchEnum("admin' or 'user") // Python's literal error lists a single expected-expression string.
				addAuthSafeValue(field, value)
				fields[key] = field
			}
		case "local_connections_allowed":
			if allowed, ok := value.(bool); ok {
				input.LocalConnectionsAllowed = allowed
			} else {
				field := typeError("bool", value)
				addAuthSafeValue(field, value)
				fields[key] = field
			}
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	return input, fields
}
