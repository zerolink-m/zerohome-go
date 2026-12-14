package httpapi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type connectionDiscoveryRepository interface {
	CheckConnectionDiscovery(context.Context, store.Principal, int64) error
}

func (s *server) registerConnectionDiscovery() error {
	if err := s.registerReadDiscovery("/v1/connections", "", s.connectionDiscoveryOperation(false), nil); err != nil {
		return err
	}
	return s.registerReadDiscovery("/v1/connections/{connection_id}", "connection_id", s.connectionDiscoveryOperation(true), s.checkConnectionDiscovery)
}

func (s *server) registerReadDiscovery(path, param string, shape object, check func(*http.Request, store.Principal, string) error) error {
	detail := param != ""
	query, _ := shape["query"].(object)
	params := object{}
	if detail {
		params[param] = object{"required": true, "type": "integer"}
		shape["path"] = object{param: object{"required": true, "schema": object{"type": "integer"}}}
	}
	data := cursedapi.Record{"schema": object{
		"path_template": path, "path_parameters": params, "methods": object{http.MethodGet: shape},
	}}
	handler := s.withMetadata(func(c *cursedapi.Context) (any, error) {
		r := c.Request
		p, err := s.discoveryPrincipal(r)
		if err == nil && detail {
			err = check(r, p, c.Param(param))
		}
		if r.Method == http.MethodOptions {
			if err != nil {
				return simpleOptions(r, []string{http.MethodOptions}, "bearer", false), nil
			}
			return readDiscoveryOptions(r, detail, query["filter"] != nil), nil
		}
		if err != nil {
			return nil, err
		}
		return cursedapi.Result{Data: data, Headers: http.Header{"Cache-Control": {"private, no-store"}}}, nil
	})
	if err := s.api.Action(http.MethodOptions, path, handler); err != nil {
		return err
	}
	if err := s.api.Action(http.MethodGet, serviceSchemaPrefix+path, handler); err != nil {
		return err
	}
	return nil
}

func (s *server) checkConnectionDiscovery(r *http.Request, p store.Principal, raw string) error {
	hidden := s.sessionError("215", "Endpoint schema not found", nil)
	repo, ok := s.sessions.(connectionDiscoveryRepository)
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "connection_id", raw)
	if !ok || len(paths) != 0 {
		return hidden
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	err := repo.CheckConnectionDiscovery(ctx, p, id)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrForbidden), errors.Is(err, store.ErrConnectionNotFound):
		return hidden
	default:
		return s.sessionFailure("check connection discovery")
	}
}

func readDiscoveryOptions(r *http.Request, detail, filter bool) cursedapi.Result {
	var functions []string
	if !detail {
		functions = []string{"GET.limit", "GET.offset", "GET.sort_by", "GET.order", "GET.search", "GET.search_method", "GET.search_column"}
		if filter {
			functions = append(functions, "GET.filter")
		}
		functions = append(functions, "GET.multi_search", "GET.pagination")
	}
	result := simpleOptions(r, []string{http.MethodGet, http.MethodOptions}, "bearer", false, functions...)
	result.Headers.Set("Cursed-Schema-Url", serviceSchemaPrefix+r.URL.EscapedPath())
	if !detail {
		result.Headers.Set("Cursed-Paging", "on")
		result.Headers.Set("Cursed-Paging-Max-Limit", strconv.Itoa(listquery.MaxLimit))
		result.Headers.Set("Cursed-Search", "on")
	}
	return result
}

func (s *server) connectionDiscoveryOperation(detail bool) object {
	fields := func(props object) object { return discoveryObject(props, slices.Sorted(maps.Keys(props))...) }
	integer, text := object{"type": "integer"}, object{"type": "string"}
	optionalInt, optionalText := object{"type": []string{"integer", "null"}}, object{"type": []string{"string", "null"}}
	connection := fields(object{
		"id": integer, "uid": integer, "provider": text, "name": text, "enabled": integer, "status": text,
		"meta": object{"type": "object"}, "last_checked_at": optionalInt, "last_synced_at": optionalInt,
		"last_sync_error": optionalText, "added_at": integer, "updated_at": integer,
	})
	codes := []string{"167", "170", "177", "189", "321"}
	if detail {
		return s.discoveryOperation("Метаданные соединения", "000", fields(object{"connection": connection}), append(codes, "215", "269")...)
	}
	settings := fields(object{
		"total": integer, "limit": integer, "offset": integer, "order": text, "sort_by": optionalText,
		"search": optionalText, "search_column": optionalText, "search_method": optionalText, "filter": optionalText,
	})
	data := fields(object{"connections": object{"type": "array", "items": connection}, "settings": settings})
	codes = append(codes, "066", "125", "127", "129", "153", "158", "297", "300", "351")
	shape := s.discoveryOperation("Метаданные соединений", "000", data, codes...)
	s.addDiscoveryResponse(shape["responses"].(map[string][]object), "019", "result_019", "Пустая страница", data)
	columns := strings.Join(connectionListColumns, ", ")
	query := readDiscoveryQuery(columns)
	query["filter"] = optionalDiscoveryString("Фильтр в формате Base64URL. Доступные поля: " + columns)
	shape["query"] = query
	return shape
}

func readDiscoveryQuery(columns string) object {
	return object{
		"limit":         object{"required": false, "schema": object{"type": "integer", "minimum": 1, "maximum": listquery.MaxLimit, "default": listquery.DefaultLimit}},
		"offset":        object{"required": false, "schema": object{"type": "integer", "minimum": 0, "default": 0}},
		"sort_by":       optionalDiscoveryString("Поля сортировки через запятую: " + columns),
		"order":         optionalDiscoveryString("asc или desc для всех полей или через запятую для каждого. Без sort_by: id asc; без order сортировка только по первому полю по возрастанию."),
		"search":        optionalDiscoveryString("Значения через запятую; требуется search_column."),
		"search_column": optionalDiscoveryString("Одно поле или по одному на каждое значение search: " + columns),
		"search_method": optionalDiscoveryString("Один метод или по одному на каждое значение search: equals, exactly, include (по умолчанию), starts, ends, exclude."),
	}
}

func (s *server) runtimeListDiscovery(summary, key string, columns []string, item object) object {
	fields := func(props object) object { return discoveryObject(props, slices.Sorted(maps.Keys(props))...) }
	integer, text := object{"type": "integer"}, object{"type": "string"}
	optionalText := object{"type": []string{"string", "null"}}
	codes := []string{"167", "170", "177", "321"}
	settings := fields(object{
		"total": integer, "limit": integer, "offset": integer, "order": text, "sort_by": optionalText,
		"search": optionalText, "search_column": optionalText, "search_method": optionalText, "filter": object{"type": "null"},
	})
	data := fields(object{key: object{"type": "array", "items": item}, "settings": settings})
	codes = append(codes, "066", "125", "127", "129", "153", "158", "297", "300", "351")
	shape := s.discoveryOperation(summary, "000", data, codes...)
	s.addDiscoveryResponse(shape["responses"].(map[string][]object), "019", "result_019", "Пустая страница", data)
	query := readDiscoveryQuery(strings.Join(columns, ", "))
	query["order"] = optionalDiscoveryString("asc или desc для всех полей или через запятую для каждого. Без sort_by: id asc; без order все поля по возрастанию.")
	shape["query"] = query
	return shape
}
