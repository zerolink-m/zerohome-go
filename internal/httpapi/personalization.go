package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type personalizationRepository interface {
	ListFavorites(context.Context, store.Principal) ([]store.Favorite, error)
	AddFavorite(context.Context, store.Principal, string, int64, int64) (store.Favorite, bool, error)
	OrderFavorites(context.Context, store.Principal, []int64) ([]store.Favorite, error)
	DeleteFavorite(context.Context, store.Principal, int64) error
	GetTileLayout(context.Context, store.Principal) (store.TileLayout, error)
	PutTileLayout(context.Context, store.Principal, string, []string) error
}

type personalizationAction int

const (
	listFavorites personalizationAction = iota + 1
	addFavorite
	orderFavorites
	deleteFavorite
	getTileLayout
	putTileLayout
)

func personalizationRoute(method, path string) (action personalizationAction, arg, allow string) {
	switch path {
	case "/v1/favorites":
		switch method {
		case http.MethodGet:
			return listFavorites, "", ""
		case http.MethodPost:
			return addFavorite, "", ""
		}
		return 0, "", "GET, OPTIONS"
	case "/v1/favorites/order":
		if method == http.MethodPut {
			return orderFavorites, "", ""
		}
		if method != http.MethodDelete {
			return 0, "", "OPTIONS, PUT"
		}
	case "/v1/tile-layout":
		if method == http.MethodGet {
			return getTileLayout, "", ""
		}
		return 0, "", "GET, OPTIONS"
	}
	if id, ok := strings.CutPrefix(path, "/v1/favorites/"); ok && id != "" && !strings.ContainsRune(id, '/') {
		if method == http.MethodDelete {
			return deleteFavorite, id, ""
		}
		return 0, "", "DELETE, OPTIONS"
	}
	if area, ok := strings.CutPrefix(path, "/v1/tile-layout/"); ok && area != "" && !strings.ContainsRune(area, '/') {
		if method == http.MethodPut {
			return putTileLayout, area, ""
		}
		return 0, "", "OPTIONS, PUT"
	}
	return 0, "", ""
}

func (s *server) servePersonalization(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(personalizationRepository)
	if !ok || r.Method == http.MethodOptions {
		return false
	}
	action, arg, allow := personalizationRoute(r.Method, r.URL.Path)
	if action == 0 && allow == "" {
		canonical := strings.TrimRight(r.URL.Path, "/")
		if canonical == r.URL.Path {
			return false
		}
		if match, _, methods := personalizationRoute(r.Method, canonical); match == 0 && methods == "" {
			return false
		}
		// FastAPI redirects slash variants before running route dependencies.
		target := *r.URL
		target.Path, target.RawPath = canonical, strings.TrimRight(target.RawPath, "/")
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
	if action == 0 {
		w.Header().Set("Allow", allow)
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	result, err := s.personalization(r, repo, action, arg)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) personalization(r *http.Request, repo personalizationRepository, action personalizationAction, arg string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	limit, capacity, refill := &s.personalizationWriteLimit, 30., 0.5
	if action == listFavorites || action == getTileLayout {
		limit, capacity, refill = &s.personalizationReadLimit, 60., 1.
	}
	remaining, retry := limit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}

	var input personalizationInput
	var err error
	if action == addFavorite || action == orderFavorites || action == putTileLayout {
		input, err = s.readPersonalizationInput(r, action)
		if err != nil {
			return result, err
		}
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

	code, key := "SUCCESS", "favorites"
	var data any
	switch action {
	case listFavorites:
		data, err = repo.ListFavorites(ctx, p)
	case addFavorite:
		var created bool
		data, created, err = repo.AddFavorite(ctx, p, input.deviceType, input.deviceID, now.Unix())
		key = "favorite"
		if created {
			code = "CREATED"
		}
	case orderFavorites:
		code = "EDITED"
		data, err = repo.OrderFavorites(ctx, p, input.ids)
	case deleteFavorite:
		path := object{}
		id := parseItemPathInt(path, "id", arg)
		if len(path) != 0 {
			return result, s.sessionError("269", "Request validation failed", object{"path": path})
		}
		code, key, data = "DELETED", "favorite", object{"id": id}
		err = repo.DeleteFavorite(ctx, p, id)
	case getTileLayout:
		key = "tile_layout"
		data, err = repo.GetTileLayout(ctx, p)
	case putTileLayout:
		if arg != "home" && arg != "cams" && arg != "switches" && arg != "connections" {
			return result, s.sessionError("269", "Request validation failed", itemField("path", "area",
				personalizationEnum(arg, "home', 'cams', 'switches' or 'connections")))
		}
		code, key, data = "EDITED", "tile_layout", object{"area": arg, "tiles": input.tiles}
		err = repo.PutTileLayout(ctx, p, arg, input.tiles)
	}
	if err != nil {
		return result, s.personalizationError(err)
	}
	return cursedapi.Result{Code: code, Data: cursedapi.Record{key: data}}, nil
}

func (s *server) personalizationError(err error) error {
	switch {
	case errors.Is(err, store.ErrUserNotFound):
		return s.sessionError("215", "Пользователь не найден", nil)
	case errors.Is(err, store.ErrFavoriteDeviceUnavailable):
		return s.sessionError("215", "Устройство недоступно", nil)
	case errors.Is(err, store.ErrFavoriteOrderUnavailable):
		return s.sessionError("215", "Запись избранного недоступна", nil)
	case errors.Is(err, store.ErrFavoriteNotFound):
		return s.sessionError("215", "Запись избранного не найдена", nil)
	case errors.Is(err, store.ErrTileUnavailable):
		return s.sessionError("269", "Плитка недоступна или принадлежит другой области", nil)
	default:
		return s.sessionFailure("personalization")
	}
}

type personalizationInput struct {
	deviceType string
	deviceID   int64
	ids        []int64
	tiles      []string
}

func (s *server) readPersonalizationInput(r *http.Request, action personalizationAction) (personalizationInput, error) {
	var out personalizationInput
	data, _, err := s.userWriteEnvelope(r)
	if err != nil {
		return out, err
	}
	key := "favorite"
	if action == orderFavorites {
		key = "favorite_order"
	} else if action == putTileLayout {
		key = "tile_layout"
	}
	raw, exists := data[key]
	if !exists {
		return out, s.authFieldError(invalidFields, key, missingObject())
	}
	input, ok := raw.(object)
	if !ok {
		return out, s.authFieldError(invalidFields, key, typeError("object", raw))
	}
	fields := object{}
	get := func(name string) (any, bool) {
		value, present := input[name]
		if !present {
			fields[name] = object{"error": "is required", "required": true}
		}
		delete(input, name)
		return value, present
	}
	if action == addFavorite {
		if value, present := get("device_type"); present {
			out.deviceType, _ = value.(string)
			if out.deviceType != "cams" && out.deviceType != "switches" {
				fields["device_type"] = personalizationEnum(value, "cams' or 'switches")
			}
		}
		if value, present := get("device_id"); present {
			var field object
			out.deviceID, field = personalizationID(value)
			if field != nil {
				fields["device_id"] = field
			}
		}
	} else if action == orderFavorites {
		if value, present := get("ids"); present {
			var field object
			out.ids, field = personalizationArray(value, personalizationID, "Duplicate favorite IDs")
			if field != nil {
				fields["ids"] = field
			}
		}
	} else if value, present := get("tiles"); present {
		var field object
		out.tiles, field = personalizationArray(value, personalizationTile, "Duplicate tile keys")
		if field != nil {
			fields["tiles"] = field
		}
	}
	for name := range input {
		fields[name] = object{"error": "unknown field", "unknown": true}
	}
	if len(fields) != 0 {
		return out, s.sessionError("269", invalidFields, object{"fields": fields})
	}
	return out, nil
}

func personalizationEnum(value any, expected string) object {
	values := strings.Split(expected, ",")
	for i, v := range values {
		values[i] = strings.Trim(strings.TrimSpace(v), "'")
	}
	field := object{"error": "invalid enum value", "enum": values}
	addAuthSafeValue(field, value)
	return field
}

func personalizationID(value any) (int64, object) {
	if authJSONType(value) != "int" {
		field := typeError("int", value)
		addAuthSafeValue(field, value)
		return 0, field
	}
	raw := value.(json.Number).String()
	n, err := strconv.ParseInt(raw, 10, 64)
	if (err != nil && strings.HasPrefix(raw, "-")) || (err == nil && n <= 0) {
		return 0, object{"error": "out of range", "min": 0, "value": value}
	}
	if err != nil || n > math.MaxInt32 {
		return 0, object{"error": "out of range", "max": math.MaxInt32, "value": value}
	}
	return n, nil
}

func personalizationTile(value any) (string, object) {
	key, ok := value.(string)
	if !ok {
		field := typeError("string", value)
		addAuthSafeValue(field, value)
		return "", field
	}
	n := utf8.RuneCountInString(key)
	if n == 0 {
		return "", object{"error": "too short", "type": "string", "min_length": 1, "actual_length": n, "value": key}
	}
	if n > 32 {
		field := object{"error": "too long", "type": "string", "max_length": 32, "actual_length": n}
		addAuthSafeValue(field, key)
		return "", field
	}
	return key, nil
}

func personalizationArray[T comparable](value any, validate func(any) (T, object), duplicateMessage string) ([]T, object) {
	items, ok := value.([]any)
	if !ok {
		field := typeError("array", value)
		addAuthSafeValue(field, value)
		return nil, field
	}
	if len(items) > store.MaxPersonalizationItems {
		return nil, object{"error": "too long", "type": "array", "max_length": store.MaxPersonalizationItems, "actual_length": len(items)}
	}
	out := make([]T, 0, len(items))
	seen := make(map[T]bool, len(items))
	duplicate := false
	for i, raw := range items {
		item, field := validate(raw)
		if field != nil {
			return nil, object{"error": fmt.Sprintf("invalid item at index %d", i), "type": "array", "items": object{"index": i, "fields": field}}
		}
		duplicate = duplicate || seen[item]
		seen[item] = true
		out = append(out, item)
	}
	if duplicate {
		return nil, object{"error": "Value error, " + duplicateMessage}
	}
	return out, nil
}
