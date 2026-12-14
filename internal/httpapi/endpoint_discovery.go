package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

// Register discovery alongside the real action, so a disabled route never
// gains a schema or an advertised method. See Python 2d9667f, app/core/cursed_api.py.
func (s *server) registerEndpointDiscovery(path, method string, contract endpointContract) error {
	// Keep an explicit allowlist even if another contract defaults to public.
	if contract.access == discoveryPublic {
		switch path {
		case clientConfigPath, clientConfigFrontendPath, clientConfigTimePath, authPrefix + "login", authPrefix + "register":
			s.publicOperations = append(s.publicOperations, publicOperation{path, method, contract.shape})
		}
	}
	auth := "off"
	methods := []string{method, http.MethodOptions}
	if method == http.MethodPost {
		methods = []string{http.MethodOptions, method}
	}
	if contract.access != discoveryPublic {
		auth = "bearer"
	}
	if err := s.api.Action(http.MethodOptions, path, s.withMetadata(func(c *cursedapi.Context) (any, error) {
		// These legacy OPTIONS advertise the implemented method even to
		// anonymous callers. Only authorized callers get the protected URL.
		showSchema := contract.access == discoveryPublic || s.checkDiscoveryBearer(c.Request, contract.access) == nil
		// Resolve against the client's origin, not the backend's HTTP scheme
		// when TLS terminates at an ingress. No forwarded headers are trusted.
		result := simpleOptions(c.Request, methods, auth, false, contract.functions...)
		if showSchema {
			result.Headers.Set("Cursed-Schema-Url", serviceSchemaPrefix+path)
		}
		return result, nil
	})); err != nil {
		return err
	}
	data := cursedapi.Record{"schema": cursedapi.Record{
		"path_template": path, "path_parameters": object{}, "methods": object{method: contract.shape},
	}}
	return s.api.Action(http.MethodGet, serviceSchemaPrefix+path, s.withMetadata(func(c *cursedapi.Context) (any, error) {
		r := c.Request
		if contract.access != discoveryPublic || len(r.Header.Values("Authorization")) != 0 {
			if err := s.checkDiscoveryBearer(r, contract.access); err != nil {
				return nil, err
			}
		}
		return cursedapi.Result{Headers: http.Header{"Cache-Control": {"private, no-store"}}, Data: data}, nil
	}))
}

func discoveryTarget(path string) (string, bool) {
	if strings.HasPrefix(path, serviceSchemaPrefix+"/") {
		return path[len(serviceSchemaPrefix):], true
	}
	return path, false
}

func (s *server) serveEndpointSchema(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.api.ServeHTTP(w, r)
		return
	}
	w.Header().Set("Allow", http.MethodGet)
	s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
}

type discoveryAuthenticator interface {
	AuthenticateDiscovery(context.Context, string, string, time.Time) (store.Principal, error)
}

func (s *server) checkDiscoveryBearer(r *http.Request, access discoveryAccess) error {
	p, err := s.discoveryPrincipal(r)
	if err == nil && access == discoveryAdmin && p.Role != "admin" {
		return s.sessionError("186", "Доступ только для администраторов", nil)
	}
	return err
}

func (s *server) discoveryPrincipal(r *http.Request) (store.Principal, error) {
	token, err := s.extractBearer(r)
	if err != nil {
		return store.Principal{}, err
	}
	// Never fall back to AuthenticateRequest: it can refresh or revoke a
	// session. Repositories without lookup support fail closed.
	repo, ok := s.sessions.(discoveryAuthenticator)
	if !ok {
		return store.Principal{}, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	p, err := repo.AuthenticateDiscovery(ctx, token, r.UserAgent(), s.now())
	switch {
	case err == nil && p.UserID > 0 && p.SessionID > 0:
		return p, nil
	case err == nil, errors.Is(err, store.ErrTokenInvalid):
		return store.Principal{}, s.sessionError("167", "Токен невалиден или отозван", nil)
	case errors.Is(err, store.ErrUserAgentMismatch):
		return store.Principal{}, s.sessionError("167", "User-Agent не совпадает с сессией", nil)
	case errors.Is(err, store.ErrTokenExpired):
		return store.Principal{}, s.sessionError("170", "Сессия истекла", nil)
	default:
		return store.Principal{}, s.sessionFailure("authenticate discovery")
	}
}

type discoveryAccess uint8

const (
	discoveryPublic discoveryAccess = iota
	discoverySession
	discoveryAdmin
)

type endpointContract struct {
	access    discoveryAccess
	functions []string
	shape     object
}

// Describe the pinned request/response shapes for the Go handlers, using the
// codes they actually emit. The per-endpoint documents are not OpenAPI.
func (s *server) authContract(name string) endpointContract {
	token := object{"token": object{"type": "string"}}
	tokenData := discoveryObject(token, "token")
	id := discoveryObject(object{"id": object{"type": "integer"}}, "id")
	bodyErrors := []string{"063", "066", "073", "260", "264", "269"}
	switch name {
	case "login", "register":
		fields := object{
			"email":    object{"type": "string", "format": "email", "maxLength": 255},
			"password": object{"type": "string", "minLength": 1, "maxLength": 128, "writeOnly": true},
		}
		key, code, summary := "credentials", "014", "Войти и получить токен сессии"
		data, required, errors := tokenData, []string{"email", "password"}, append(bodyErrors, "113", "319")
		if name == "register" {
			key, code, summary = "user", "039", "Зарегистрировать пользователя и создать сессию"
			fields["name"] = object{"type": "string", "minLength": 1, "maxLength": 64}
			fields["surname"] = object{"type": "string", "minLength": 1, "maxLength": 64}
			required = append(required, "name", "surname")
			data = discoveryObject(object{"user": id, "token": token["token"]}, "user", "token")
			errors = append(bodyErrors, "115", "321")
		}
		input := discoveryObject(fields, required...)
		input["additionalProperties"] = false
		shape := s.discoveryOperation(summary, code, data, errors...)
		shape["request"] = object{"required": true, "content_type": "application/json", "body_schema": discoveryObject(object{
			"data": discoveryObject(object{key: input}, key),
			"options": object{"type": []string{"object", "null"}, "properties": object{
				"partial_allowed": object{"type": "boolean"},
			}},
		}, "data")}
		shape["query"] = object{"partial_allowed": optionalDiscoveryString("true/false (также 1/0, yes/no, on/off); options.partial_allowed в теле имеет приоритет.")}
		return endpointContract{shape: shape}
	case "new-refresh":
		shape := s.discoveryOperation("Однократно обменять прежний токен сессии", "036", tokenData, "139", "167", "170", "172", "174", "177", "321")
		shape["description"] = "Принимается действительный прежний session JWT; после обмена он больше не действует."
		if s.authConfig.LegacySessionSecret == "" {
			delete(shape["responses"].(map[string][]object), "200")
			shape["description"] = "Обмен отключён: не настроен ключ прежних session JWT."
		}
		return endpointContract{access: discoverySession, shape: shape}
	case "logout":
		return endpointContract{access: discoverySession, shape: s.discoveryOperation("Завершить текущую сессию", "034", discoveryObject(object{"session": id}, "session"), "167", "170", "177", "321")}
	default:
		panic("missing auth discovery contract: " + name)
	}
}

func (s *server) clientConfigContract(path string) endpointContract {
	text := object{"type": "string"}
	config := func(fields object, required ...string) object {
		return discoveryObject(object{"config": discoveryObject(fields, required...)}, "config")
	}
	switch path {
	case clientConfigFrontendPath:
		return endpointContract{shape: s.discoveryOperation("Версия приложения", "000", config(object{"version": text}, "version"))}
	case clientConfigTimePath:
		return endpointContract{shape: s.discoveryOperation("Текущее серверное время в секундах Unix UTC", "000", discoveryObject(object{"time": object{"type": "integer"}}, "time"), "321")}
	case clientConfigPath:
		data := config(object{"version": text, "actual_version": text}, "version", "actual_version")
		shape := s.discoveryOperation("Проверить совместимость версии фронтенда", "000", data, "059", "387", "321")
		shape["query"] = object{"v": optionalDiscoveryString("Client version: vMAJOR.MINOR.PATCH-Channel")}
		shape["description"] = "Укажите v в формате vMAJOR.MINOR.PATCH-Release|Beta|Alpha."
		s.addDiscoveryResponse(shape["responses"].(map[string][]object), "384", "result_384", "Доступно необязательное обновление фронтенда.", data)
		// The legacy function name denotes the compatibility check, not an HTTP header.
		return endpointContract{shape: shape, functions: []string{"GET.x-client-version"}}
	default:
		panic("missing config discovery contract: " + path)
	}
}

func optionalDiscoveryString(description string) object {
	return object{"required": false, "schema": object{"type": []string{"string", "null"}, "default": nil, "description": description}}
}

func discoveryObject(fields object, required ...string) object {
	return object{"type": "object", "properties": fields, "required": required}
}

func (s *server) discoveryOperation(summary, success string, data object, errorCodes ...string) object {
	responses := make(map[string][]object)
	s.addDiscoveryResponse(responses, success, "result", summary, data)
	for _, number := range append(errorCodes, "314", "332") {
		s.addDiscoveryResponse(responses, number, "error_"+number, s.api.Profile.ByNumber(number).Detail, nil)
	}
	return object{"summary": summary, "responses": responses}
}

func (s *server) addDiscoveryResponse(responses map[string][]object, number, name, description string, data object) {
	code := s.api.Profile.ByNumber(number)
	errorShape := object{"type": "object", "maxProperties": 0}
	if data == nil {
		data = object{"type": "object", "maxProperties": 0}
		errorShape = discoveryObject(object{"error": object{"type": "string"}}, "error")
	}
	body := discoveryObject(object{
		"code": object{"type": "string", "const": code.Number}, "code_detail": object{"type": "string"},
		"data": data, "error": errorShape,
		"metadata": discoveryObject(object{
			"request_id": object{"type": "string", "format": "uuid"}, "generated_at": object{"type": "integer"},
			"duration": object{"type": "number"}, "cursed_version": object{"const": CursedVersion},
		}, "request_id", "generated_at", "duration", "cursed_version"),
	}, "code", "code_detail", "data", "error", "metadata")
	body["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	status := strconv.Itoa(code.HTTPStatus)
	responses[status] = append(responses[status], object{
		"name": name, "code": code.Number, "code_name": code.Name, "description": description,
		"content_type": "application/json", "body_schema": body,
	})
}
