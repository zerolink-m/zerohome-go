package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type motionReadRepository interface {
	ReadMotionEvent(context.Context, store.Principal, int64) (store.MotionEventMetadata, error)
	ListMotionEvents(context.Context, store.Principal, int64, store.RuntimeQuery) ([]store.MotionEventMetadata, int, error)
}

var motionListColumns = []string{"id", "detected_at", "object_type", "confidence", "object_size", "license_plate"}

func (s *server) serveMotionRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(motionReadRepository)
	if !ok {
		return false
	}
	target, schema := discoveryTarget(r.URL.Path)
	rawID, detail := strings.CutPrefix(target, "/v1/motion_events/")
	if !detail {
		path, ok := strings.CutPrefix(target, "/v1/cams/")
		if !ok {
			return false
		}
		var suffix string
		rawID, suffix, _ = strings.Cut(path, "/")
		if suffix != "motion_events" {
			return false
		}
	}
	if rawID == "" || strings.ContainsRune(rawID, '/') {
		return false
	}
	if schema || r.Method == http.MethodOptions {
		if strings.Count(r.URL.EscapedPath(), "/") != strings.Count(r.URL.Path, "/") {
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
	if r.Method != http.MethodGet {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.readMotionMetadata(r, repo, rawID, detail)
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readMotionMetadata(r *http.Request, repo motionReadRepository, rawID string, detail bool) (result cursedapi.Result, err error) {
	now := s.now()
	const capacity, refill = 60, 1
	remaining, retry := s.motionReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	var q runtimeQuery
	if !detail {
		parsed, err := parseMotionQuery(r.URL.Query())
		if err != nil {
			return result, s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
		}
		q = parsed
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
	field := "cam_id"
	if detail {
		field = "event_id"
	}
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, field, rawID)
	if len(paths) != 0 {
		return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}
	if detail {
		e, err := repo.ReadMotionEvent(ctx, p, id)
		if err != nil {
			return result, s.motionReadError(err)
		}
		return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"motion_event": safeMotionMetadata(e)}}, nil
	}
	rows, total, err := repo.ListMotionEvents(ctx, p, id, q.RuntimeQuery)
	if err != nil {
		return result, s.motionReadError(err)
	}
	code := "SUCCESS"
	if len(rows) == 0 {
		code = "EMPTY_RESULT"
		rows = []store.MotionEventMetadata{}
	}
	for i := range rows {
		rows[i] = safeMotionMetadata(rows[i])
	}
	return cursedapi.Result{Code: code, Data: cursedapi.Record{"motion_events": rows, "settings": q.Settings(total)}}, nil
}

func (s *server) motionReadError(err error) error {
	var badInteger store.MotionSearchIntegerError
	switch {
	case errors.Is(err, store.ErrMotionEventNotFound):
		return s.sessionError("215", "Событие не найдено", nil)
	case errors.Is(err, store.ErrCameraNotFound):
		return s.sessionError("215", "Камера не найдена", nil)
	case errors.Is(err, store.ErrForbidden):
		return s.sessionError("189", "Нет доступа к этой камере", nil)
	case errors.As(err, &badInteger):
		return s.sessionError("066", "Invalid query parameters", itemField("query", "search", cursedapi.Record{
			"error": "must be an integer for this column", "type": "int", "value": badInteger.Value,
		}))
	default:
		return s.sessionFailure("read motion event metadata")
	}
}

var motionPhotoBasename = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

func safeMotionMetadata(e store.MotionEventMetadata) store.MotionEventMetadata {
	// The Python writer stores a generated basename. Do not expose paths,
	// URLs, or signed object references in a malformed legacy row.
	if !motionPhotoBasename.MatchString(e.PhotoFilename) {
		e.PhotoFilename = ""
	}
	return e
}

func parseMotionQuery(params url.Values) (runtimeQuery, *listquery.Error) {
	const maxLimit = store.MotionEventMaxLimit
	// Handle the gap between the motion and shared paging maxima. The
	// dependency rejects filter first and parses offset before checking bounds.
	if limits := params["limit"]; len(limits) > 0 && !params.Has("filter") {
		n, ok := listquery.ParsePythonDecimal(limits[len(limits)-1])
		if ok && n.IsInt64() && n.Int64() > maxLimit && n.Int64() <= listquery.MaxLimit {
			validOffset := true
			if offsets := params["offset"]; len(offsets) != 0 {
				_, validOffset = listquery.ParsePythonDecimal(offsets[len(offsets)-1])
			}
			if validOffset {
				return runtimeQuery{}, runtimeQueryError("158", "Limit is above the maximum", "limit", "above maximum", map[string]any{
					"type": "int", "max": maxLimit, "value": n.Int64(),
				})
			}
		}
	}
	q, err := parseRuntimeQuery(params, motionListColumns, motionListColumns)
	if err != nil {
		if field, ok := err.Query["limit"].(map[string]any); ok && field["max"] != nil {
			field["max"] = maxLimit
		}
		return runtimeQuery{}, err
	}
	if !params.Has("limit") {
		q.Limit = 50
	}
	if len(q.Sort) == 0 {
		// Python replaces even an explicitly supplied order in this case.
		q.echo["order"] = "desc"
	}
	return q, nil
}
