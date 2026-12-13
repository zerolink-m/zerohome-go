package httpapi

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
)

type accountInput struct{ email, password, name, surname string }

const invalidFields = "Some fields are invalid"

type object = map[string]any

func (s *server) authInput(r *http.Request, registration bool) (accountInput, error) {
	var input accountInput
	const maxBody = 16 << 10
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if len(raw) > maxBody {
		return input, s.sessionError("260", "The request body is too large", nil)
	}
	if err != nil {
		return input, s.sessionError("063", "Invalid JSON body", nil)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return input, s.sessionError("073", "The request body is empty", nil)
	}
	ctype, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";")
	ctype = strings.ToLower(strings.TrimSpace(ctype))
	if ctype != "application/json" {
		field := object{"error": "must be application/json", "type": "string"}
		if ctype != "" {
			field["value"] = ctype
		}
		return input, s.sessionError("264", "Content-Type must be application/json", object{"headers": object{"Content-Type": field}})
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value any
	if !utf8.Valid(raw) || d.Decode(&value) != nil || d.Decode(new(any)) != io.EOF {
		return input, s.sessionError("063", "Invalid JSON body", nil)
	}
	body, ok := value.(object)
	if !ok {
		return input, s.authFieldError("Request body must be an object", "data", missingObject())
	}
	if body["data"] == nil {
		return input, s.authFieldError(invalidFields, "data", missingObject())
	}
	data, ok := body["data"].(object)
	if !ok {
		return input, s.authFieldError(invalidFields, "data", typeError("object", body["data"]))
	}
	if err := s.validateAuthOptions(r, body["options"]); err != nil {
		return input, err
	}
	key := "credentials"
	if registration {
		key = "user"
	}
	v, exists := data[key]
	if !exists {
		return input, s.authFieldError(invalidFields, key, missingObject())
	}
	props, ok := v.(object)
	if !ok {
		return input, s.authFieldError(invalidFields, key, typeError("object", v))
	}

	fields := object{}
	specs := map[string]struct {
		value *string
		max   int
	}{
		"email": {&input.email, 255}, "password": {&input.password, 128},
	}
	if registration {
		specs["name"] = struct {
			value *string
			max   int
		}{&input.name, 64}
		specs["surname"] = struct {
			value *string
			max   int
		}{&input.surname, 64}
	}
	for k := range props {
		if _, ok := specs[k]; !ok {
			fields[k] = object{"error": "unknown field", "unknown": true}
		}
	}
	for k, spec := range specs {
		value, ok := props[k]
		if !ok {
			fields[k] = object{"error": "is required", "required": true}
			continue
		}
		text, ok := value.(string)
		var field object
		if !ok {
			field = typeError("string", value)
		} else if size := utf8.RuneCountInString(text); size > spec.max {
			field = object{"error": "too long", "type": "string", "max_length": spec.max, "actual_length": size}
		} else if size == 0 && k != "email" {
			field = object{"error": "too short", "type": "string", "min_length": 1, "actual_length": 0}
		} else if k == "email" {
			text, ok = normalizeEmail(text)
			if !ok {
				field = object{"error": "invalid format", "type": "string", "format": "email"}
			}
		}
		if field != nil {
			if k != "password" {
				addAuthSafeValue(field, value)
			}
			fields[k] = field
			continue
		}
		*spec.value = text
	}
	if len(fields) != 0 {
		return input, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return input, nil
}

func normalizeEmail(raw string) (string, bool) {
	addr, err := mail.ParseAddress(strings.TrimSpace(raw))
	if err != nil {
		return "", false
	}
	local, domain, ok := strings.Cut(addr.Address, "@")
	if !ok || local == "" || !strings.Contains(domain, ".") || strings.HasSuffix(domain, ".") || strings.HasPrefix(domain, "[") || strings.ContainsAny(local, "\" @") || strings.ContainsFunc(local, unicode.IsControl) {
		return "", false
	}
	return strings.ToLower(addr.Address), true
}

func (s *server) validateAuthOptions(r *http.Request, raw any) error {
	if raw != nil {
		opts, ok := raw.(object)
		if !ok {
			return s.authFieldError(invalidFields, "options", typeError("object", raw))
		}
		if v, ok := opts["partial_allowed"]; ok {
			if _, ok := v.(bool); !ok {
				return s.authFieldError(invalidFields, "options", object{"error": "nested validation failed", "nested": object{"partial_allowed": typeError("bool", v)}})
			}
			return nil
		}
	}
	if values := r.URL.Query()["partial_allowed"]; len(values) != 0 {
		v := values[len(values)-1]
		switch strings.ToLower(v) {
		case "true", "1", "yes", "on", "false", "0", "no", "off":
		default:
			return s.sessionError("066", "Invalid query parameters", object{"query": object{"partial_allowed": object{"error": "must be a boolean", "type": "bool", "value": v}}})
		}
	}
	return nil
}

func (s *server) authFieldError(message, key string, field object) error {
	return s.sessionError("269", message, cursedapi.Record{"fields": object{key: field}})
}

func missingObject() object {
	return object{"error": "is required", "type": "object", "required": true}
}

func typeError(want string, value any) object {
	return object{"error": "type mismatch", "type": want, "actual_type": authJSONType(value)}
}

func authJSONType(value any) string {
	switch v := value.(type) {
	case bool:
		return "bool"
	case string:
		return "string"
	case json.Number:
		if strings.ContainsAny(v.String(), ".eE") {
			return "float"
		}
		return "int"
	case []any:
		return "array"
	case object:
		return "object"
	default:
		return "null"
	}
}

func addAuthSafeValue(field object, value any) {
	switch v := value.(type) {
	case string:
		if runes := []rune(v); len(runes) > 200 {
			v = string(runes[:200]) + "..."
		}
		field["value"] = v
	case nil, bool, json.Number:
		field["value"] = v
	}
}
