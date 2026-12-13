package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type invitationWriteRepository interface {
	CreateInvitation(context.Context, store.Principal, store.NewInvitation, time.Time) (store.InvitationWrite, error)
	AcceptInvitation(context.Context, store.Principal, int64, time.Time) (store.InvitationWrite, bool, error)
	DeclineInvitation(context.Context, store.Principal, int64) error
	DeleteInvitation(context.Context, store.Principal, int64) error
}

func (s *server) registerInvitationWriteCodes() error {
	for _, code := range []struct{ name, number, detail string }{
		{"INVITATION_INVALID", "390", "The invitation is invalid."},
		{"INVITATION_ALREADY_EXISTS", "396", "The recipient is already invited to this device."},
		{"INVITATION_OWNER_FORBIDDEN", "397", "The device owner cannot be invited to the device."},
	} {
		if _, err := s.api.Profile.Register(code.name, code.number, code.detail, http.StatusBadRequest); err != nil {
			return err
		}
	}
	return nil
}

func invitationWriteRoute(method, path string) (action, id string) {
	const root = "/v1/invitations"
	if method == http.MethodPost && path == root {
		return "create", ""
	}
	segment, ok := strings.CutPrefix(path, root+"/")
	if !ok || segment == "" {
		return "", ""
	}
	id, suffix, hasSuffix := strings.Cut(segment, "/")
	if method == http.MethodDelete && !hasSuffix {
		return "delete", id
	}
	if method == http.MethodPost && id != "" && (suffix == "accept" || suffix == "decline") {
		return suffix, id
	}
	return "", ""
}

func (s *server) serveInvitationWrite(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(invitationWriteRepository)
	if !ok {
		return false
	}
	path := strings.TrimRight(r.URL.Path, "/")
	action, id := invitationWriteRoute(r.Method, path)
	if action == "" {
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
	result, err := s.invitationWrite(r, repo, action, id)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) invitationWrite(r *http.Request, repo invitationWriteRepository, action, rawID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 20., 20. / 60.
	remaining, retry := s.invitationWriteLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}

	var input store.NewInvitation
	var err error
	if action == "create" {
		input, err = s.readNewInvitation(r)
	} else if action == "delete" {
		err = s.readInvitationDeleteEnvelope(r)
	}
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
	var id int64
	if action != "create" {
		path := object{}
		id = parseItemPathInt(path, "id", rawID)
		if len(path) != 0 {
			return result, s.sessionError("269", "Request validation failed", object{"path": path})
		}
	}
	var data any
	var code string
	switch action {
	case "create":
		data, err = repo.CreateInvitation(ctx, p, input, now)
		code = "CREATED"
	case "accept":
		var changed bool
		data, changed, err = repo.AcceptInvitation(ctx, p, id, now)
		code = "NOT_CHANGED"
		if changed {
			code = "EDITED"
		}
	case "decline":
		err = repo.DeclineInvitation(ctx, p, id)
		code, data = "DELETED", object{"id": id}
	case "delete":
		err = repo.DeleteInvitation(ctx, p, id)
		code, data = "DELETED", object{"id": id}
	}
	if err != nil {
		return result, s.invitationWriteError(action, err)
	}
	return cursedapi.Result{Code: code, Data: object{"invitation": data}}, nil
}

func (s *server) invitationWriteError(action string, err error) error {
	switch {
	case errors.Is(err, store.ErrUserNotFound):
		return s.sessionError("215", "Пользователь не найден", nil)
	case errors.Is(err, store.ErrInvitationWriteNotFound):
		return s.sessionError("215", "Приглашение не найдено", nil)
	case errors.Is(err, store.ErrInvitationWriteDeviceNotFound):
		return s.sessionError("215", "Устройство не найдено", nil)
	case errors.Is(err, store.ErrInvitationWriteConnectionAbsent):
		return s.sessionError("215", "Соединение не найдено", nil)
	case errors.Is(err, store.ErrInvitationWriteRecipientAbsent):
		return s.sessionError("215", "Приглашённый пользователь не найден", nil)
	case errors.Is(err, store.ErrInvitationWriteCovered):
		return s.sessionError("396", "У этого пользователя уже есть приглашение на соединение", nil)
	case errors.Is(err, store.ErrInvitationWriteDuplicate):
		return s.sessionError("396", "Этот email уже приглашён на устройство", nil)
	case errors.Is(err, store.ErrInvitationWriteOwner):
		if action == "accept" {
			return s.sessionError("397", "Нельзя пригласить владельца соединения", nil)
		}
		return s.sessionError("397", "Нельзя пригласить владельца устройства", nil)
	case errors.Is(err, store.ErrInvitationWriteInvalid):
		return s.sessionError("390", "Этот email уже приглашён на устройство", nil)
	case errors.Is(err, store.ErrInvitationWriteForbidden):
		message := "Удалять может только отправитель, получатель или admin"
		switch action {
		case "create":
			message = "Приглашения может создавать только владелец или admin"
		case "accept":
			message = "Принять приглашение может только приглашённый пользователь или admin"
		case "decline":
			message = "Отклонить приглашение может только приглашённый пользователь или admin"
		}
		return s.sessionError("189", message, nil)
	default:
		return s.sessionFailure("invitation mutation")
	}
}

func (s *server) readInvitationDeleteEnvelope(r *http.Request) error {
	_, _, err := s.userWriteEnvelope(r)
	var actionErr *cursedapi.Error
	if errors.As(err, &actionErr) && actionErr.Name == s.api.Profile.ByNumber("073").Name {
		return s.validateAuthOptions(r, nil)
	}
	return err
}

func (s *server) readNewInvitation(r *http.Request) (store.NewInvitation, error) {
	var input store.NewInvitation
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return input, err
	}
	raw, exists := data["invitation"]
	if !exists {
		return input, s.authFieldError(invalidFields, "invitation", missingObject())
	}
	props, ok := raw.(object)
	if !ok {
		return input, s.authFieldError(invalidFields, "invitation", typeError("object", raw))
	}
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
	if len(fields) != 0 {
		return input, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return input, nil
}

// The reference schema's int field is coercive and has no positivity bound.
func invitationWriteInputID(value any) (int64, object) {
	switch v := value.(type) {
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return n, nil
		}
		if strings.ContainsAny(string(v), ".eE") {
			if f, err := v.Float64(); err == nil && f >= math.MinInt64 && f < -float64(math.MinInt64) {
				if math.Trunc(f) == f {
					return int64(f), nil
				}
				return 0, object{"error": "Input should be a valid integer, got a number with a fractional part", "type": "int"}
			}
		}
		return 0, object{"error": "Input should be a valid integer", "type": "int"}
	case string:
		path := object{}
		n := parseItemPathInt(path, "device_id", v)
		if len(path) == 0 {
			return n, nil
		}
		return 0, path["device_id"].(object)
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, typeError("int", v)
	}
}
