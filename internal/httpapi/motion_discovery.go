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
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type motionDiscoveryRepository interface {
	CheckMotionDiscovery(context.Context, store.Principal, int64, bool) error
}

func (s *server) registerMotionDiscovery() error {
	for _, route := range []struct {
		path, field string
		detail      bool
	}{
		{"/v1/cams/{cam_id}/motion_events", "cam_id", false},
		{"/v1/motion_events/{event_id}", "event_id", true},
	} {
		shape := s.motionDiscoveryOperation(route.detail)
		shape["path"] = object{route.field: object{"required": true, "schema": object{"type": "integer"}}}
		data := cursedapi.Record{"schema": object{
			"path_template": route.path, "path_parameters": object{route.field: object{"required": true, "type": "integer"}},
			"methods": object{http.MethodGet: shape},
		}}
		handler := s.withMetadata(func(c *cursedapi.Context) (any, error) {
			r := c.Request
			err := s.checkMotionDiscovery(r, c.Param(route.field), route.detail)
			if r.Method == http.MethodOptions {
				if err != nil {
					return simpleOptions(r, []string{http.MethodOptions}, "bearer", false), nil
				}
				return motionReadOptions(r, route.detail), nil
			}
			if err != nil {
				return nil, err
			}
			return cursedapi.Result{Data: data, Headers: http.Header{"Cache-Control": {"private, no-store"}}}, nil
		})
		if err := s.api.Action(http.MethodOptions, route.path, handler); err != nil {
			return err
		}
		if err := s.api.Action(http.MethodGet, serviceSchemaPrefix+route.path, handler); err != nil {
			return err
		}
	}
	return nil
}

func (s *server) checkMotionDiscovery(r *http.Request, raw string, detail bool) error {
	p, err := s.discoveryPrincipal(r)
	if err != nil {
		return err
	}
	hidden := s.sessionError("215", "Endpoint schema not found", nil)
	repo, ok := s.sessions.(motionDiscoveryRepository)
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "id", raw)
	if !ok || len(paths) != 0 {
		return hidden
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	err = repo.CheckMotionDiscovery(ctx, p, id, detail)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrForbidden), errors.Is(err, store.ErrCameraNotFound), errors.Is(err, store.ErrMotionEventNotFound):
		return hidden
	default:
		return s.sessionFailure("check motion discovery")
	}
}

func motionReadOptions(r *http.Request, detail bool) cursedapi.Result {
	var functions []string
	if !detail {
		functions = []string{"GET.limit", "GET.offset", "GET.sort_by", "GET.order", "GET.search", "GET.search_method", "GET.search_column", "GET.multi_search", "GET.pagination"}
	}
	result := simpleOptions(r, []string{http.MethodGet, http.MethodOptions}, "bearer", false, functions...)
	result.Headers.Set("Cursed-Schema-Url", serviceSchemaPrefix+r.URL.EscapedPath())
	if !detail {
		result.Headers.Set("Cursed-Paging", "on")
		result.Headers.Set("Cursed-Paging-Max-Limit", strconv.Itoa(store.MotionEventMaxLimit))
		result.Headers.Set("Cursed-Search", "on")
	}
	return result
}

func (s *server) motionDiscoveryOperation(detail bool) object {
	fields := func(props object) object { return discoveryObject(props, slices.Sorted(maps.Keys(props))...) }
	integer, number, text := object{"type": "integer"}, object{"type": "number"}, object{"type": "string"}
	optionalInt, optionalText := object{"type": []string{"integer", "null"}}, object{"type": []string{"string", "null"}}
	event := fields(object{
		"id": integer, "cam_id": integer, "detected_at": integer, "object_type": text,
		"confidence": number, "object_size": number, "license_plate": optionalText, "photo_filename": text,
		"bbox_x": optionalInt, "bbox_y": optionalInt, "bbox_width": optionalInt, "bbox_height": optionalInt,
		"notified_user_ids": optionalText,
	})
	codes := []string{"167", "170", "177", "189", "215", "269", "321"}
	if detail {
		return s.discoveryOperation("Метаданные события движения", "000", fields(object{"motion_event": event}), codes...)
	}
	settings := fields(object{
		"total": integer, "limit": integer, "offset": integer, "order": text, "sort_by": optionalText,
		"search": optionalText, "search_column": optionalText, "search_method": optionalText, "filter": object{"type": "null"},
	})
	data := fields(object{"motion_events": object{"type": "array", "items": event}, "settings": settings})
	codes = append(codes, "066", "125", "127", "129", "153", "158", "297", "300", "351")
	shape := s.discoveryOperation("Метаданные событий движения камеры", "000", data, codes...)
	s.addDiscoveryResponse(shape["responses"].(map[string][]object), "019", "result_019", "Пустая страница", data)
	columns := strings.Join(motionListColumns, ", ")
	shape["query"] = object{
		"limit":         object{"required": false, "schema": object{"type": "integer", "minimum": 1, "maximum": store.MotionEventMaxLimit, "default": 50}},
		"offset":        object{"required": false, "schema": object{"type": "integer", "minimum": 0, "default": 0}},
		"sort_by":       optionalDiscoveryString("Поля сортировки через запятую: " + columns),
		"order":         optionalDiscoveryString("asc или desc для всех полей или через запятую для каждого. Без sort_by: detected_at desc, id asc; с sort_by по умолчанию asc."),
		"search":        optionalDiscoveryString("Значения через запятую; требуется search_column."),
		"search_column": optionalDiscoveryString("Одно поле или по одному на каждое значение search: " + columns),
		"search_method": optionalDiscoveryString("Один метод или по одному на каждое значение search: equals, exactly, include (по умолчанию), starts, ends, exclude."),
	}
	return shape
}
