package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type connectionCreateRepository interface {
	CreateDisabledConnection(context.Context, store.Principal, store.DisabledConnection, time.Time) (store.ConnectionMetadata, error)
}

type connectionBulkCreateRepository interface {
	CreateDisabledConnections(context.Context, store.Principal, []store.DisabledConnection, time.Time) ([]store.ConnectionMetadata, error)
}

type connectionCreateFailure struct {
	Index int    `json:"id"`
	Error object `json:"error"`
}

const activationUnsupported = "Provider activation and synchronization are not supported"

func (s *server) serveConnectionCreate(w http.ResponseWriter, r *http.Request) bool {
	path, trailingSlash := strings.CutSuffix(r.URL.Path, "/")
	if r.Method != http.MethodPost {
		return false
	}
	single, ok := s.sessions.(connectionCreateRepository)
	batch, bulkOK := s.sessions.(connectionBulkCreateRepository)
	bulk := path == "/v1/connections/bulk"
	if bulk && !bulkOK || !bulk && (path != "/v1/connections" || !ok) {
		return false
	}
	return s.serveConnectionWrite(w, r, &s.connectionWriteLimit, path, trailingSlash, func(now time.Time) (cursedapi.Result, error) {
		return s.createConnections(r, single, batch, bulk, now)
	})
}

func (s *server) createConnections(r *http.Request, single connectionCreateRepository, batch connectionBulkCreateRepository, bulk bool, now time.Time) (cursedapi.Result, error) {
	var result cursedapi.Result
	data, partial, err := s.userWriteEnvelope(r)
	if err != nil {
		return result, err
	}
	inputs, failed, err := s.readConnectionCreates(data, bulk, partial)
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
	if len(failed) > 0 && !(bulk && partial) {
		var detail object
		if bulk {
			detail = itemField("fields", "connections", object{"items": object{"index": failed[0].Index, "fields": failed[0].Error}})
		}
		return result, s.sessionError("353", activationUnsupported, detail)
	}
	rows := []store.ConnectionMetadata{}
	if !bulk {
		var row store.ConnectionMetadata
		row, err = single.CreateDisabledConnection(ctx, p, inputs[0], now)
		rows = append(rows, row)
	} else if len(inputs) > 0 {
		rows, err = batch.CreateDisabledConnections(ctx, p, inputs, now)
	}
	switch {
	case errors.Is(err, store.ErrConnectionKeyUnavailable):
		return result, s.sessionError("373", "Secure credential storage is unavailable", nil)
	case errors.Is(err, store.ErrForbidden):
		return result, s.connectionReadError(err)
	case err != nil || len(rows) != len(inputs):
		return result, s.sessionFailure("create disabled connection")
	}
	for i, row := range rows {
		if !inputs[i].Matches(p, row) {
			return result, s.sessionFailure("invalid disabled connection projection")
		}
		rows[i] = row.ForPrincipal(p)
	}
	if !bulk {
		return cursedapi.Result{Code: "CREATED", Data: object{"connection": rows[0]}}, nil
	}
	if len(failed) == 0 {
		return cursedapi.Result{Code: "CREATED", Data: object{"connections": rows}}, nil
	}
	result = cursedapi.Result{Code: "PARTIALLY_CREATED", Data: object{"connections": object{"succeeded": rows, "failed": failed}}}
	if len(rows) == 0 {
		for _, failure := range failed {
			if failure.Error["fields"] != nil {
				return result, s.sessionError("269", "Validation error", nil)
			}
		}
		return result, s.sessionError("353", activationUnsupported, nil)
	}
	return result, nil
}

func (s *server) readConnectionCreates(data object, bulk, partial bool) ([]store.DisabledConnection, []connectionCreateFailure, error) {
	items := []any{data["connection"]}
	if bulk {
		const key = "connections"
		raw, present := data[key]
		if !present {
			return nil, nil, s.authFieldError(invalidFields, key, object{"error": "is required", "required": true, "type": "array"})
		}
		var ok bool
		items, ok = raw.([]any)
		if !ok {
			return nil, nil, s.authFieldError(invalidFields, key, typeError("array", raw))
		}
		if len(items) == 0 {
			return nil, nil, s.sessionError("073", "The request body is empty", nil)
		}
		if len(items) > store.MaxConnectionBulk {
			return nil, nil, s.sessionError("132", fmt.Sprintf("At most %d items per bulk request", store.MaxConnectionBulk), itemField("fields", key, object{
				"error": "too many items", "type": "array", "max_length": store.MaxConnectionBulk, "actual_length": len(items),
			}))
		}
	} else if _, present := data["connection"]; !present {
		return nil, nil, s.authFieldError(invalidFields, "connection", missingObject())
	}
	inputs := make([]store.DisabledConnection, 0, len(items))
	var failed []connectionCreateFailure
	for i, raw := range items {
		var fields, detail object
		if props, ok := raw.(object); ok {
			input, invalid := validateConnectionCreate(props)
			if len(invalid) == 0 {
				// Omitted enabled defaults to 1. Never silently downgrade activation.
				if cameraFlagOff(props["enabled"]) {
					inputs = append(inputs, input)
				} else {
					failed = append(failed, connectionCreateFailure{i, object{"error": activationUnsupported}})
				}
				continue
			}
			fields = invalid
			if !bulk {
				return nil, nil, s.sessionError("269", invalidFields, object{"fields": fields})
			}
			detail = object{"error": "nested validation failed", "nested": fields}
		} else {
			detail = typeError("object", raw)
			if !bulk {
				return nil, nil, s.authFieldError(invalidFields, "connection", detail)
			}
			fields = object{"data": detail}
		}
		if !partial {
			return nil, nil, s.authFieldError(invalidFields, "connections", object{
				"error": fmt.Sprintf("invalid item at index %d", i), "type": "array",
				"items": object{"index": i, "fields": detail},
			})
		}
		failed = append(failed, connectionCreateFailure{i, object{"error": "Validation error", "fields": fields}})
	}
	return inputs, failed, nil
}

func validateConnectionCreate(props object) (store.DisabledConnection, object) {
	fields := object{}
	for key := range props {
		switch key {
		case "provider", "name", "meta", "enabled":
		default:
			fields[key] = object{"error": "unknown field", "unknown": true}
		}
	}
	provider, _ := props["provider"].(string)
	if provider != "tuya_cloud" && provider != "ufanet-smart-home" {
		fields["provider"] = userPatchEnum("'tuya_cloud' or 'ufanet-smart-home'")
	}
	name, field := userPatchString(props["name"], store.MaxConnectionNameLength)
	if field != nil {
		fields["name"] = field
	}
	meta, ok := props["meta"].(object)
	if !ok {
		fields["meta"] = typeError("object", props["meta"])
	}
	if value, present := props["enabled"]; present {
		if flag, _ := userPatchFlag(value); flag == nil || *flag == 0 && !cameraFlagOff(value) {
			fields["enabled"] = userPatchEnum("0 or 1")
		}
	}
	for _, key := range []string{"provider", "name", "meta"} {
		if _, present := props[key]; !present {
			fields[key] = object{"error": "is required", "required": true}
		}
	}
	if len(fields) != 0 {
		return store.DisabledConnection{}, fields
	}
	input, err := store.NewDisabledConnection(provider, *name, meta)
	if err != nil {
		fields["meta"] = object{"error": "invalid provider metadata"}
	}
	return input, fields
}
