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

type cameraDiscoveryRepository interface {
	CheckCameraDiscovery(context.Context, store.Principal, int64) error
}

func (s *server) checkCameraDiscovery(r *http.Request, p store.Principal, raw string) error {
	hidden := s.sessionError("215", "Endpoint schema not found", nil)
	repo, ok := s.sessions.(cameraDiscoveryRepository)
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "id", raw)
	if !ok || len(paths) != 0 {
		return hidden
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	err := repo.CheckCameraDiscovery(ctx, p, id)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrForbidden), errors.Is(err, store.ErrCameraNotFound):
		return hidden
	default:
		return s.sessionFailure("check camera discovery")
	}
}

func (s *server) cameraDiscoveryOperation(detail bool) object {
	integer, text := object{"type": "integer"}, object{"type": "string"}
	optionalInt, optionalText := object{"type": []string{"integer", "null"}}, object{"type": []string{"string", "null"}}
	// Describe common metadata only, not source locations or owner-only fields.
	props := object{
		"id": integer, "owner": integer, "name": text, "enabled": integer, "protocol": optionalText,
		"port": integer, "control_protocol": optionalText, "onvif_enabled": integer,
		"onvif_snapshot_enabled": integer, "onvif_ptz_enabled": integer, "record": integer, "record_type": optionalText,
		"last_used": optionalInt, "last_used_by": optionalInt, "last_watched": optionalInt, "last_watched_by": optionalInt,
		"updated_at": integer, "added_at": integer,
	}
	item := discoveryObject(props, slices.Sorted(maps.Keys(props))...)
	if detail {
		return s.discoveryOperation("Метаданные камеры", "000", discoveryObject(object{"cam": item}, "cam"), "167", "170", "177", "321", "215", "269")
	}
	return s.runtimeListDiscovery("Метаданные камер", "cams", cameraListColumns, item)
}
