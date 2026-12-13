package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type switchCreateRepository interface {
	CreateSwitches(context.Context, store.Principal, []store.ManualSwitch, bool, time.Time) ([]store.SwitchCreateResult, error)
}

func validateSwitchCreate(props object) (store.ManualSwitch, object) {
	var empty store.ManualSwitch
	fields := object{}
	for k := range props {
		switch k {
		case "name", "enabled", "notify", "control_protocol", "control_metadata":
		default:
			fields[k] = object{"error": "unknown field", "unknown": true}
		}
	}
	name, ok := props["name"].(string)
	if !ok && props["name"] != nil {
		fields["name"] = typeError("string", props["name"])
	} else if n := utf8.RuneCountInString(name); n > 255 {
		fields["name"] = object{"error": "too long", "type": "string", "max_length": 255, "actual_length": n}
	}
	flag := func(key string) int64 {
		value, invalid := userPatchFlag(props[key])
		if invalid != nil {
			fields[key] = invalid
		}
		if value == nil {
			return 0
		}
		return *value
	}
	enabled, notify := flag("enabled"), flag("notify")
	protocol, _ := props["control_protocol"].(string)
	if _, present := props["control_protocol"]; !present {
		fields["control_protocol"] = object{"error": "is required", "required": true}
	} else if protocol != "tuya_local" && protocol != "tuya_cloud" && protocol != "custom" {
		fields["control_protocol"] = userPatchEnum("'tuya_local', 'tuya_cloud' or 'custom'")
	}
	meta, ok := props["control_metadata"].(object)
	if raw, present := props["control_metadata"]; present && !ok {
		fields["control_metadata"] = typeError("object", raw)
	}
	if len(fields) != 0 {
		return empty, fields
	}
	input, err := store.NewManualSwitch(name, enabled, notify, protocol, meta)
	if err != nil {
		// Never reflect credentials or request URLs in validation failures.
		fields["control_metadata"] = object{"error": "invalid or unsupported switch metadata"}
	}
	return input, fields
}

func switchCreateFailure(err error) (string, string) {
	switch {
	case errors.Is(err, store.ErrSwitchTuyaLocalDenied):
		return "385", "У пользователя не включён флаг allow_tuya_local"
	case errors.Is(err, store.ErrSwitchAddressDenied):
		return "189", "У владельца выключателя нет разрешения на локальные адреса"
	default:
		return "", ""
	}
}

func (s *server) createSwitches(r *http.Request, repo switchCreateRepository, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitSwitchWrite(r, now); err != nil {
		return result, err
	}
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	partial = bulk && partial
	var inputs []store.ManualSwitch
	var invalid []object
	if bulk {
		inputs, invalid, err = readSwitchBatch(s, data, partial, validateSwitchCreate)
	} else {
		var input store.ManualSwitch
		input, err = readSwitchInput(s, data, validateSwitchCreate)
		inputs, invalid = []store.ManualSwitch{input}, []object{nil}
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
	if p.UserID <= 0 || p.Role != "user" && p.Role != "admin" {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	valid := make([]store.ManualSwitch, 0, len(inputs))
	for i, in := range inputs {
		if invalid[i] == nil {
			valid = append(valid, in)
		}
	}
	var rows []store.SwitchCreateResult
	if len(valid) > 0 {
		rows, err = repo.CreateSwitches(ctx, p, valid, partial, now)
		if err != nil {
			if code, detail := switchCreateFailure(err); code != "" {
				return result, s.sessionError(code, detail, nil)
			}
			return result, s.sessionFailure("create switches")
		}
		if len(rows) != len(valid) {
			return result, s.sessionFailure("incomplete switch creation results")
		}
	}
	succeeded := make([]store.SwitchMetadata, 0, len(valid))
	failed := make([]object, 0)
	common := ""
	for i, failure := range invalid {
		cause := "269"
		if failure == nil {
			item := rows[0]
			rows = rows[1:]
			if item.Err == nil {
				row := item.Switch
				if row.ID <= 0 || row.Owner != p.UserID || row.Notify == nil || row.ControlProtocol == nil || len(row.ControlMetadata) == 0 {
					return result, s.sessionFailure("invalid created switch projection")
				}
				succeeded = append(succeeded, row)
				continue
			}
			code, detail := switchCreateFailure(item.Err)
			if !partial || code == "" {
				return result, s.sessionFailure("unexpected switch creation failure")
			}
			cause = code
			failure = object{"error": detail}
		}
		if common == "" {
			common = cause
		} else if common != cause {
			common = "269"
		}
		failed = append(failed, object{"id": i, "error": failure})
	}
	if !bulk {
		return cursedapi.Result{Code: "CREATED", Data: object{"switch": succeeded[0]}}, nil
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "CREATED", Data: object{"switches": succeeded}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_CREATED", Data: object{"switches": object{"succeeded": succeeded, "failed": failed}}}
	if len(succeeded) == 0 {
		return result, s.sessionError(common, failed[0]["error"].(object)["error"].(string), nil)
	}
	return result, nil
}
