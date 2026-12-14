package httpapi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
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
	if detail {
		return s.discoveryOperation("Метаданные выключателя", "000", discoveryObject(object{"switch": item}, "switch"), "167", "170", "177", "321", "215", "269")
	}
	return s.runtimeListDiscovery("Метаданные выключателей", "switches", switchColumns, item)
}
