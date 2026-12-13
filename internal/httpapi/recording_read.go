package httpapi

import (
	"cmp"
	"container/heap"
	"context"
	"errors"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/cursedapi-go/protocol"
	"github.com/zerolink-m/zerohome-go/internal/listquery"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/text/cases"
)

type recordingReadRepository interface {
	ReadCameraRecordingDirectory(context.Context, store.Principal, int64) (store.CameraRecordingDirectory, error)
}

var recordingListColumns = []string{"id", "filename", "format", "started_at", "size_bytes"}

func (s *server) serveRecordingRead(w http.ResponseWriter, r *http.Request) bool {
	repo, ok := s.sessions.(recordingReadRepository)
	if !ok || s.recordingRoot == "" || r.Method != http.MethodGet {
		return false
	}
	path, ok := strings.CutPrefix(r.URL.Path, "/v1/cams/")
	if !ok {
		return false
	}
	cameraID, rest, ok := strings.Cut(path, "/")
	if !ok || cameraID == "" {
		return false
	}
	operation, recordingID, detail := strings.Cut(rest, "/")
	if operation != "recordings" || (detail && (recordingID == "" || strings.ContainsRune(recordingID, '/'))) {
		return false
	}
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.readRecordings(r, repo, cameraID, recordingID)
	if errors.Is(err, store.ErrRecordingNotConfigured) {
		// This ZeroHome-specific code is absent from the pinned base profile.
		s.writeError(w, r, protocol.Code{Number: "389", Detail: "Recording is not configured for this camera.", HTTPStatus: http.StatusConflict},
			"Запись не настроена для этой камеры")
	} else {
		s.writeSessionItems(w, r, result, err)
	}
	return true
}

func (s *server) readRecordings(r *http.Request, repo recordingReadRepository, rawID, recordingID string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	// The Python camera and recording metadata routes share the cams_read budget.
	const capacity, refill = 60, 1
	remaining, retry := s.cameraReadLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	var q runtimeQuery
	var params url.Values
	if recordingID == "" {
		params = r.URL.Query()
		parsed, err := parseRuntimeQuery(params, recordingListColumns, recordingListColumns)
		if err != nil {
			return result, s.sessionError(err.Code, err.Message, cursedapi.Record{"query": err.Query})
		}
		q = parsed
		if len(q.Sort) == 0 && !params.Has("order") {
			q.echo["order"] = "desc"
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	principal, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if principal.UserID <= 0 {
		return result, s.sessionError("167", "Токен невалиден или отозван", nil)
	}
	paths := cursedapi.Record{}
	id := parseItemPathInt(paths, "id", rawID)
	if len(paths) != 0 {
		return result, s.sessionError("269", "Request validation failed", cursedapi.Record{"path": paths})
	}
	dir, err := repo.ReadCameraRecordingDirectory(ctx, principal, id)
	switch {
	case errors.Is(err, store.ErrCameraNotFound):
		return result, s.sessionError("215", "Camera not found", nil)
	case errors.Is(err, store.ErrRecordingCloudCamera):
		return result, s.sessionError("269", "Локальная запись недоступна для облачной камеры", nil)
	case errors.Is(err, store.ErrRecordingNotConfigured):
		return result, err
	case err != nil:
		return result, s.sessionFailure("read recording directory")
	}
	if !store.MatchesCameraRecordingDirectory(s.recordingRoot, id, dir.Path) {
		return result, s.sessionError("215", "Recording not found", nil)
	}
	if recordingID != "" {
		row, err := recording.Read(ctx, s.recordingRoot, dir.Path, recordingID)
		switch {
		case errors.Is(err, recording.ErrNotFound), errors.Is(err, recording.ErrDirectory):
			return result, s.sessionError("215", "Recording not found", nil)
		case err != nil:
			return result, s.sessionFailure("read recording metadata")
		}
		return cursedapi.Result{Code: "SUCCESS", Data: cursedapi.Record{"recording": row}}, nil
	}
	from, err := s.recordingTimeBound(params, "from")
	if err != nil {
		return result, err
	}
	to, err := s.recordingTimeBound(params, "to")
	if err != nil {
		return result, err
	}
	rows, total, err := readRecordingPage(ctx, s.recordingRoot, dir.Path, q, from, to)
	var invalidNumber *recordingSearchError
	switch {
	case errors.As(err, &invalidNumber):
		return result, s.sessionError("066", "Invalid query parameters", itemField("query", "search", cursedapi.Record{
			"error": "must be an integer for this column", "type": "int", "value": invalidNumber.value,
		}))
	case err != nil:
		return result, s.sessionFailure("list recording metadata")
	}
	code := "SUCCESS"
	if len(rows) == 0 {
		code = "EMPTY_RESULT"
	}
	return cursedapi.Result{Code: code, Data: cursedapi.Record{"recordings": rows, "settings": q.Settings(total)}}, nil
}

func (s *server) recordingTimeBound(params url.Values, key string) (*big.Int, error) {
	values := params[key]
	if len(values) == 0 {
		return nil, nil
	}
	raw := values[len(values)-1]
	n, ok := listquery.ParsePythonDecimal(raw)
	if !ok {
		return nil, s.sessionError("066", "Invalid query parameters", itemField("query", key, cursedapi.Record{
			"error": "must be an integer", "type": "int", "actual_type": "string", "value": raw,
		}))
	}
	return n, nil
}

type recordingSearchError struct{ value string }

func (*recordingSearchError) Error() string { return "invalid recording search number" }

func recordingText(row recording.Metadata, field string) string {
	switch field {
	case "id":
		return row.ID
	case "filename":
		return row.Filename
	default:
		return row.Format
	}
}

func recordingNumber(row recording.Metadata, field string) (int64, bool) {
	switch field {
	case "started_at":
		return row.StartedAt, true
	case "size_bytes":
		return row.SizeBytes, true
	}
	return 0, false
}

type rankedRecording struct {
	row   recording.Metadata
	index int
}

type recordingPageHeap struct {
	items   []rankedRecording
	compare func(a, b rankedRecording) int
}

func (h recordingPageHeap) Len() int           { return len(h.items) }
func (h recordingPageHeap) Less(i, j int) bool { return h.compare(h.items[i], h.items[j]) > 0 }
func (h recordingPageHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *recordingPageHeap) Push(v any)        { h.items = append(h.items, v.(rankedRecording)) }
func (h *recordingPageHeap) Pop() any {
	last := len(h.items) - 1
	v := h.items[last]
	h.items[last] = rankedRecording{}
	h.items = h.items[:last]
	return v
}

func readRecordingPage(ctx context.Context, root, path string, q runtimeQuery, from, to *big.Int) ([]recording.Metadata, int, error) {
	compare := func(a, b rankedRecording) int {
		for _, term := range q.Sort {
			var order int
			if av, numeric := recordingNumber(a.row, term.Field); numeric {
				bv, _ := recordingNumber(b.row, term.Field)
				order = cmp.Compare(av, bv)
			} else {
				order = strings.Compare(recordingText(a.row, term.Field), recordingText(b.row, term.Field))
			}
			if order != 0 {
				if term.Desc {
					return -order
				}
				return order
			}
		}
		if order := cmp.Compare(a.row.StartedAt, b.row.StartedAt); order != 0 {
			if len(q.Sort) != 0 || q.echo["order"] == "desc" {
				return -order
			}
			return order
		}
		return cmp.Compare(a.index, b.index)
	}
	page := recordingPageHeap{compare: compare}
	total := 0
	end := math.MaxInt
	if q.Offset <= math.MaxInt-q.Limit {
		end = q.Offset + q.Limit
	}
	fold := cases.Fold()
	type operand struct {
		folded  string
		integer *big.Int
	}
	operands := make([]operand, len(q.Search))
	for i, term := range q.Search {
		if _, numeric := recordingNumber(recording.Metadata{}, term.Field); numeric && (term.Method == "equals" || term.Method == "exactly") {
			operands[i].integer, _ = listquery.ParsePythonDecimal(term.Value)
		} else {
			operands[i].folded = fold.String(term.Value)
		}
	}
	var timestamp big.Int
	err := recording.Walk(ctx, root, path, func(row recording.Metadata) error {
		timestamp.SetInt64(row.StartedAt)
		if (from != nil && timestamp.Cmp(from) < 0) || (to != nil && timestamp.Cmp(to) > 0) {
			return nil
		}
		for i, term := range q.Search {
			var actual string
			if n, numeric := recordingNumber(row, term.Field); numeric {
				if term.Method == "equals" || term.Method == "exactly" {
					want := operands[i].integer
					if want == nil {
						return &recordingSearchError{term.Value}
					}
					if !want.IsInt64() || n != want.Int64() {
						return nil
					}
					continue
				}
				actual = strconv.FormatInt(n, 10)
			} else {
				actual = fold.String(recordingText(row, term.Field))
			}
			if !recordingTextMatch(actual, operands[i].folded, term.Method) {
				return nil
			}
		}
		item := rankedRecording{row: row, index: total}
		total++
		if page.Len() < end {
			heap.Push(&page, item)
		} else if compare(item, page.items[0]) < 0 {
			page.items[0] = item
			heap.Fix(&page, 0)
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if total <= q.Offset {
		return []recording.Metadata{}, total, nil
	}
	// The heap holds the best offset+limit matches; pop just the page, from
	// last to first, without a second sort over everything before the offset.
	rows := make([]recording.Metadata, min(q.Limit, total-q.Offset))
	for i := len(rows) - 1; i >= 0; i-- {
		rows[i] = heap.Pop(&page).(rankedRecording).row
	}
	return rows, total, nil
}

func recordingTextMatch(actual, expected, method string) bool {
	switch method {
	case "equals", "exactly":
		return actual == expected
	case "include":
		return strings.Contains(actual, expected)
	case "starts":
		return strings.HasPrefix(actual, expected)
	case "ends":
		return strings.HasSuffix(actual, expected)
	case "exclude":
		return !strings.Contains(actual, expected)
	}
	return false
}
