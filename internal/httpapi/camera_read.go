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

type cameraReadRepository interface {
	ReadCameraMetadata(context.Context, store.Principal, int64) (store.CameraMetadata, error)
	ListCameraMetadata(context.Context, store.Principal, store.RuntimeQuery) ([]store.CameraMetadata, int, error)
}

var cameraListColumns = []string{"id", "name", "address", "protocol", "enabled", "added_at", "updated_at"}

func (s *server) serveCameraRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(cameraReadRepository)
	target, schema := discoveryTarget(r.URL.Path)
	if !ok || !schema && r.Method != http.MethodOptions && r.Method != http.MethodGet {
		return false
	}
	const base = "/v1/cams"
	var id string
	var bulk bool
	if target != base {
		id, ok = strings.CutPrefix(target, base+"/")
		id, bulk = strings.CutPrefix(id, "bulk/")
		if !ok || id == "" || strings.ContainsRune(id, '/') {
			return false
		}
		if _, ok := repo.(cameraBulkRepository); bulk && !ok {
			return false
		}
	}
	if schema || r.Method == http.MethodOptions {
		if bulk || id == "bulk" || strings.Count(r.URL.EscapedPath(), "/") != strings.Count(r.URL.Path, "/") {
			return false
		}
		w.Header().Set("Cache-Control", "private, no-store")
		if schema {
			s.serveEndpointSchema(w, r)
		} else {
			s.api.ServeHTTP(w, r)
		}
		return true
	}
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.readCameraMetadata(r, repo, id, bulk)
	s.writeSessionItems(w, r, result, err)
	return true
}

type cameraBulkRepository interface {
	ReadCameraMetadataBulk(context.Context, store.Principal, []int64) ([]store.CameraMetadata, error)
}

func (s *server) limitCameraRead(r *http.Request, now time.Time) error {
	const capacity, refill = 60, 1
	remaining, retry := s.cameraReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	return nil
}

func (s *server) readCameraMetadata(r *http.Request, repo cameraReadRepository, rawID string, bulk bool) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	if err := s.limitCameraRead(r, now); err != nil {
		return result, err
	}
	var query runtimeQuery
	if rawID == "" {
		q, err := parseRuntimeQuery(r.URL.Query(), cameraListColumns, cameraListColumns)
		if err != nil {
			return result, s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
		}
		query = q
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
	if bulk {
		ids, err := s.parseBulkSessionIDs(rawID)
		if err != nil {
			return result, err
		}
		rows, err := repo.(cameraBulkRepository).ReadCameraMetadataBulk(ctx, p, ids)
		if errors.Is(err, store.ErrCameraNotFound) {
			return result, s.sessionError("215", "Camera not found", nil)
		}
		if err != nil {
			return result, s.sessionFailure("bulk read camera metadata")
		}
		for i := range rows {
			rows[i] = restrictCamera(rows[i], p)
		}
		return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"cams": rows}}, nil
	}
	if rawID != "" {
		paths := cursedapi.Record{}
		id := parseItemPathInt(paths, "id", rawID)
		if len(paths) != 0 {
			return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
		}
		cam, err := repo.ReadCameraMetadata(ctx, p, id)
		if errors.Is(err, store.ErrCameraNotFound) {
			return result, s.sessionError("215", "Camera not found", nil)
		}
		if err != nil {
			return result, s.sessionFailure("read camera metadata")
		}
		return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"cam": restrictCamera(cam, p)}}, nil
	}
	for i, term := range query.Search {
		if !store.CameraNumericSearch(term.Field) || (term.Method != "equals" && term.Method != "exactly") {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(term.Value), 10, 64)
		if err != nil {
			return result, s.sessionError("066", "Invalid query parameters", itemField("query", "search", cursedapi.Record{
				"error": "must be an integer for this column", "type": "int", "value": term.Value,
			}))
		}
		query.Search[i].Value = strconv.FormatInt(n, 10)
	}
	rows, total, err := repo.ListCameraMetadata(ctx, p, query.RuntimeQuery)
	if err != nil {
		return result, s.sessionFailure("list camera metadata")
	}
	result.Code = "SUCCESS"
	if len(rows) == 0 {
		result.Code = "EMPTY_RESULT"
		rows = []store.CameraMetadata{}
	}
	for i := range rows {
		rows[i] = restrictCamera(rows[i], p)
	}
	result.Data = cursedapi.Record{"cams": rows, "settings": query.Settings(total)}
	return result, nil
}

// Apply invitee redaction even if a different repository returns private fields
// for a shared row. Source addresses and paths can contain inline secrets.
func restrictCamera(cam store.CameraMetadata, p store.Principal) store.CameraMetadata {
	if p.Role != "admin" && cam.Owner != p.UserID {
		cam.CameraOwnerMetadata = nil
		cam.Address = nil
		cam.Path = ""
	}
	return cam
}
