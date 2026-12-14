package httpapi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type switchDiscoveryRepository interface {
	CheckSwitchDiscovery(context.Context, store.Principal, int64) error
}

func (s *server) checkSwitchDiscovery(r *http.Request, p store.Principal, raw string) error {
	hidden := s.sessionError("215", "Endpoint schema not found", nil)
	repo, ok := s.sessions.(switchDiscoveryRepository)
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "switch_id", raw)
	if !ok || len(paths) != 0 {
		return hidden
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	err := repo.CheckSwitchDiscovery(ctx, p, id)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrForbidden), errors.Is(err, store.ErrSwitchNotFound):
		return hidden
	default:
		return s.sessionFailure("check switch discovery")
	}
}

func (s *server) switchDiscoveryOperation(detail bool) object {
	fields := func(props object) object { return discoveryObject(props, slices.Sorted(maps.Keys(props))...) }
	integer, text := object{"type": "integer"}, object{"type": "string"}
	optionalInt, optionalText := object{"type": []string{"integer", "null"}}, object{"type": []string{"string", "null"}}
	// Describe only the common read projection. Children are at most one level deep.
	props := object{
		"id": integer, "owner": integer, "name": text, "enabled": integer, "control_protocol": optionalText,
		"state": integer, "state_updated_at": integer, "last_used": optionalInt, "last_used_by": optionalInt,
		"updated_at": integer, "added_at": integer, "children": object{"type": "null"},
	}
	child := fields(maps.Clone(props))
	props["children"] = object{"type": []string{"array", "null"}, "items": child}
	item := fields(props)
	codes := []string{"167", "170", "177", "321"}
	if detail {
		return s.discoveryOperation("Метаданные выключателя", "000", fields(object{"switch": item}), append(codes, "215", "269")...)
	}
	settings := fields(object{
		"total": integer, "limit": integer, "offset": integer, "order": text, "sort_by": optionalText,
		"search": optionalText, "search_column": optionalText, "search_method": optionalText, "filter": object{"type": "null"},
	})
	data := fields(object{"switches": object{"type": "array", "items": item}, "settings": settings})
	codes = append(codes, "066", "125", "127", "129", "153", "158", "297", "300", "351")
	shape := s.discoveryOperation("Метаданные выключателей", "000", data, codes...)
	s.addDiscoveryResponse(shape["responses"].(map[string][]object), "019", "result_019", "Пустая страница", data)
	query := readDiscoveryQuery(strings.Join(switchColumns, ", "))
	query["order"] = optionalDiscoveryString("asc или desc для всех полей или через запятую для каждого. Без sort_by: id asc; без order все поля по возрастанию.")
	shape["query"] = query
	return shape
}
