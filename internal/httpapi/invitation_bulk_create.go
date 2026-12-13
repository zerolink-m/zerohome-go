package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type invitationBulkCreateRepository interface {
	CreateInvitations(context.Context, store.Principal, []store.NewInvitation, bool, time.Time) ([]store.InvitationCreateResult, error)
}

type invitationBulkCreateFailure struct {
	ID    int    `json:"id"`
	Error object `json:"error"`
	code  string
}

func (s *server) serveInvitationBulkCreate(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(invitationBulkCreateRepository)
	if !ok || r.Method != http.MethodPost || strings.TrimRight(r.URL.Path, "/") != "/v1/invitations/bulk" {
		return false
	}
	if r.URL.Path != "/v1/invitations/bulk" {
		target := *r.URL
		target.Path, target.RawPath = "/v1/invitations/bulk", strings.TrimRight(target.RawPath, "/")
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
	result, err := s.invitationBulkCreate(r, repo)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) invitationBulkCreate(r *http.Request, repo invitationBulkCreateRepository) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.invitationWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	const key = "invitations"
	raw, present := data[key]
	if !present {
		return result, s.authFieldError(invalidFields, key, object{"error": "is required", "required": true, "type": "array"})
	}
	items, ok := raw.([]any)
	if !ok {
		return result, s.authFieldError(invalidFields, key, typeError("array", raw))
	}
	if len(items) == 0 {
		return result, s.sessionError("073", "The request body is empty", nil)
	}
	if len(items) > store.MaxInvitationCreateBulk {
		return result, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxInvitationCreateBulk), itemField("fields", key, object{
			"error": "too many items", "type": "array", "max_length": store.MaxInvitationCreateBulk, "actual_length": len(items),
		}))
	}

	valid := make([]store.NewInvitation, 0, len(items))
	indices := make([]int, 0, len(items))
	failed := make([]invitationBulkCreateFailure, 0)
	for i, raw := range items {
		var input store.NewInvitation
		var fields, itemError object
		if props, ok := raw.(object); ok {
			input, fields = validateNewInvitationBulkItem(props)
			if len(fields) != 0 {
				itemError = object{"error": "nested validation failed", "nested": fields}
			}
		} else {
			itemError = typeError("object", raw)
			addAuthSafeValue(itemError, raw)
			fields = object{"data": itemError}
		}
		if itemError != nil {
			if !partial {
				return result, s.authFieldError(invalidFields, key, object{
					"error": fmt.Sprintf("invalid item at index %d", i), "type": "array",
					"items": object{"index": i, "fields": itemError},
				})
			}
			failed = append(failed, invitationBulkCreateFailure{i, object{"error": "Validation error", "fields": fields}, "269"})
			continue
		}
		valid = append(valid, input)
		indices = append(indices, i)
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

	succeeded := make([]store.InvitationWrite, 0, len(valid))
	if len(valid) != 0 {
		rows, err := repo.CreateInvitations(ctx, p, valid, partial, now)
		if err != nil {
			return result, s.invitationBulkCreateError(err)
		}
		if len(rows) != len(valid) {
			return result, s.sessionFailure("create invitations bulk")
		}
		for i, row := range rows {
			if row.Err == nil {
				succeeded = append(succeeded, row.Invitation)
				continue
			}
			mapped := s.invitationBulkCreateError(row.Err)
			if !partial {
				return result, mapped
			}
			var actionErr *cursedapi.Error
			if !errors.As(mapped, &actionErr) {
				return result, mapped
			}
			code := s.api.Profile.Code(actionErr.Name).Number
			if code == "332" {
				return result, mapped
			}
			failed = append(failed, invitationBulkCreateFailure{indices[i], userMutationErrorObject(actionErr), code})
		}
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "CREATED", Data: object{key: succeeded}}, nil
	}
	slices.SortFunc(failed, func(a, b invitationBulkCreateFailure) int { return a.ID - b.ID })
	result = cursedapi.Result{Code: "PARTIALLY_CREATED", Data: object{key: object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) != 0 {
		return result, nil
	}
	first := failed[0].code
	homogeneous, invitationOnly := true, true
	for _, item := range failed {
		homogeneous = homogeneous && item.code == first
		invitationOnly = invitationOnly && (item.code == "390" || item.code == "396" || item.code == "397")
	}
	code := first
	if !homogeneous {
		code = "269"
		if invitationOnly {
			code = "390"
		}
	}
	return result, s.sessionError(code, failed[0].Error["error"].(string), nil)
}

func (s *server) invitationBulkCreateError(err error) error {
	switch {
	case errors.Is(err, store.ErrInvitationBulkRepeat):
		return s.sessionError("390", "Этот email повторяется в запросе для устройства", nil)
	case errors.Is(err, store.ErrInvitationBulkPartialRepeat):
		return s.sessionError("396", "Этот email повторяется в запросе для устройства", nil)
	case errors.Is(err, store.ErrInvitationBulkInsertInvalid):
		return s.sessionError("390", "Приглашение уже существует", nil)
	case errors.Is(err, store.ErrInvitationBulkInsertConflict):
		return s.sessionError("396", "Приглашение уже существует", nil)
	default:
		return s.invitationWriteError("create", err)
	}
}

// Keep the same field rules as the single-create endpoint while letting the
// bulk parser place errors under either an item index or a failed entry.
func validateNewInvitationBulkItem(props object) (store.NewInvitation, object) {
	var input store.NewInvitation
	fields := object{}
	for _, name := range []string{"device_type", "device_id", "email"} {
		value, present := props[name]
		if !present {
			fields[name] = object{"error": "is required", "required": true}
			continue
		}
		var field object
		switch name {
		case "device_type":
			input.DeviceType, _ = value.(string)
			if input.DeviceType != "cams" && input.DeviceType != "switches" && input.DeviceType != "connections" {
				field = personalizationEnum(value, "cams', 'switches' or 'connections")
			}
		case "device_id":
			input.DeviceID, field = invitationWriteInputID(value)
		case "email":
			if text, ok := value.(string); !ok {
				field = typeError("string", value)
			} else if input.Email, ok = normalizeUserPatchEmail(text); !ok {
				field = object{"error": "invalid format", "type": "string", "format": "email"}
			}
		}
		if field != nil {
			addAuthSafeValue(field, value)
			fields[name] = field
		}
	}
	for name := range props {
		if name != "device_type" && name != "device_id" && name != "email" {
			fields[name] = object{"error": "unknown field", "unknown": true}
		}
	}
	return input, fields
}
