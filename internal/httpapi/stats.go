package httpapi

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type statsRepository interface {
	ReadUserStats(context.Context, store.Principal, time.Time) (store.UserStats, error)
	ReadCameraStats(context.Context, store.Principal) (store.CameraStats, error)
	ReadMotionStats(context.Context, store.Principal, time.Time) (store.MotionStats, error)
}

const (
	statsPath          = "/v1/stats"
	statsSampleLimit   = 1000 // As in the pinned collector, retain only recent samples per endpoint.
	statsEndpointLimit = 128  // Bound memory independently of the caller's route classification.
)

var statsSections = []string{"system", "streams", "cameras", "recordings", "motion", "users", "errors", "performance"}

func statsSection(path string) (string, bool) {
	if path == statsPath {
		return "", true
	}
	section, ok := strings.CutPrefix(path, statsPath+"/")
	return section, ok && slices.Contains(statsSections, section)
}

func (s *server) serveStats(w http.ResponseWriter, r *http.Request) bool {
	targetPath, schema := discoveryTarget(r.URL.Path)
	path, trailingSlash := strings.CutSuffix(targetPath, "/")
	section, ok := statsSection(path)
	if !ok || s.sessions == nil || (schema && trailingSlash) {
		return false
	}
	if schema {
		s.serveEndpointSchema(w, r)
		return true
	}
	if trailingSlash {
		target := *r.URL
		target.Path, target.RawPath = path, strings.TrimSuffix(target.RawPath, "/")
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
	if r.Method == http.MethodOptions {
		s.api.ServeHTTP(w, r)
		return true
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
		return true
	}
	w.Header().Set("Cache-Control", "private, no-store")
	result, err := s.readStats(r, section)
	if err == nil {
		scope := "process"
		switch section {
		case "":
			scope = "mixed"
		case "users", "motion", "cameras":
			scope = "database"
		case "recordings":
			scope = "local"
		}
		w.Header().Set("Cursed-Stats-Scope", scope)
	}
	s.writeSessionItems(w, r, result, err)
	return true
}

func (s *server) readStats(r *http.Request, section string) (cursedapi.Result, error) {
	var result cursedapi.Result
	now := s.now()
	const capacity, refill = 20, 20.0 / 60
	remaining, retry := s.statsLimit.take(s.clientIP(r), now, capacity, refill)
	if retry > 0 {
		info := r.Context().Value(requestKey{}).(requestInfo)
		writeLimitHeaders(info.overrides, now, remaining, retry, capacity, refill)
		return result, s.sessionError("321", "Слишком много запросов, попробуйте позже", nil)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	principal, err := s.authenticateSession(ctx, r, now)
	if err != nil {
		return result, err
	}
	if principal.UserID <= 0 || principal.Role != "admin" {
		return result, s.sessionError("186", "Доступ только для администраторов", nil)
	}
	var period int64
	if section == "" || section == "motion" {
		var field cursedapi.Record
		period, field = parseStatsPeriod(r.URL.RawQuery)
		if field != nil {
			return result, s.sessionError("066", "Invalid query parameters", cursedapi.Record{
				"query": cursedapi.Record{"period": field},
			})
		}
	}

	sections := []string{section}
	if section == "" {
		sections = statsSections
	}
	// Share one authentication, timestamp and deadline across the entire read.
	// Missing collectors are null in the aggregate, but a failed read must
	// never be mistaken for an empty or unconfigured collector.
	data := cursedapi.Record{}
	for _, name := range sections {
		value, err := s.collectStats(ctx, principal, name, now, period)
		if err != nil {
			return result, s.sessionFailure("read " + name + " statistics")
		}
		if value == nil && section != "" {
			return result, s.sessionError("353", "Statistics for this section are not available in the Go service", nil)
		}
		data[name] = value
	}
	return cursedapi.Result{Code: "SUCCESS", Data: data}, nil
}

func (s *server) collectStats(ctx context.Context, principal store.Principal, section string, now time.Time, period int64) (any, error) {
	switch section {
	case "system":
		return s.stats.system(now), nil
	case "streams":
		return s.stats.streams(s.hlsWatchEpisodes.count(now)), nil
	case "errors":
		return s.stats.errors(), nil
	case "performance":
		return s.stats.performance(), nil
	case "recordings":
		repo, ok := s.sessions.(interface {
			ReadRecordingStatsCameraIDs(context.Context, store.Principal, string) ([]int64, error)
		})
		if !ok || s.recordingRoot == "" || runtime.GOOS != "linux" {
			return nil, nil
		}
		ids, err := repo.ReadRecordingStatsCameraIDs(ctx, principal, s.recordingRoot)
		if err != nil {
			return nil, err
		}
		totals, err := recording.Aggregate(ctx, s.recordingRoot, ids)
		if err != nil {
			return nil, err
		}
		return cursedapi.Record{
			"total_recordings": totals.Count,
			"total_size_gb":    roundStats(float64(totals.Bytes) / (1 << 30)),
			"total_size_bytes": totals.Bytes,
		}, nil
	case "users", "motion", "cameras":
		if repo, ok := s.sessions.(statsRepository); ok {
			return readDatabaseStats(ctx, repo, principal, section, now, period)
		}
	}
	return nil, nil
}

func readDatabaseStats(ctx context.Context, repo statsRepository, p store.Principal, section string, now time.Time, period int64) (any, error) {
	switch section {
	case "users":
		return repo.ReadUserStats(ctx, p, now)
	case "cameras":
		stats, err := repo.ReadCameraStats(ctx, p)
		// Go does not collect the Python supervisor's ingest telemetry.
		return struct {
			store.CameraStats
			Ingest any `json:"ingest"`
		}{CameraStats: stats}, err
	default: // motion
		stats, err := repo.ReadMotionStats(ctx, p, now.Add(-time.Duration(period)*time.Hour))
		stats.AvgConfidence = roundStats(stats.AvgConfidence)
		return struct {
			store.MotionStats
			PeriodHours int64 `json:"period_hours"`
		}{MotionStats: stats, PeriodHours: period}, err
	}
}

// Only the aggregate and motion endpoints accept a period (default 24 hours).
func parseStatsPeriod(rawQuery string) (int64, cursedapi.Record) {
	query, _ := url.ParseQuery(strings.ReplaceAll(rawQuery, ";", "%3B"))
	values := query["period"]
	if len(values) == 0 {
		return 24, nil
	}
	raw := values[len(values)-1]
	fields := cursedapi.Record{}
	period := parseItemPathInt(fields, "period", raw)
	if field, ok := fields["period"].(cursedapi.Record); ok {
		return 0, field
	}
	if chars := []rune(raw); len(chars) > 200 {
		raw = string(chars[:200]) + "..."
	}
	switch {
	case period < 1:
		return 0, cursedapi.Record{"error": "out of range", "min": 1, "value": raw}
	case period > 168:
		return 0, cursedapi.Record{"error": "out of range", "max": 168, "value": raw}
	default:
		return period, nil
	}
}

// statsCollector is local to one HTTP server. The middleware supplies response
// start times and known route labels, never request URLs or auth data.
type statsCollector struct {
	started      time.Time
	activeFMP4   atomic.Int64
	activeWebRTC atomic.Int64
	mu           sync.Mutex
	endpoints    map[string]*statsDurationWindow
	status       [200]uint64 // 400–599, indexed by status minus 400.
}

type statsDurationWindow struct {
	samples []time.Duration
	next    int
}

func (w *statsDurationWindow) add(sample time.Duration) {
	if len(w.samples) < statsSampleLimit {
		w.samples = append(w.samples, sample)
		return
	}
	w.samples[w.next] = sample
	w.next = (w.next + 1) % statsSampleLimit
}

func (w *statsDurationWindow) summary() cursedapi.Record {
	minTime, maxTime := w.samples[0], w.samples[0]
	var total float64
	for _, sample := range w.samples {
		minTime, maxTime = min(minTime, sample), max(maxTime, sample)
		total += float64(sample)
	}
	return cursedapi.Record{
		"count":  len(w.samples),
		"avg_ms": roundStats(total / float64(len(w.samples)) / float64(time.Millisecond)),
		"min_ms": roundStats(float64(minTime) / float64(time.Millisecond)),
		"max_ms": roundStats(float64(maxTime) / float64(time.Millisecond)),
	}
}

func (c *statsCollector) record(method, route string, status int, elapsed time.Duration) {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
	default:
		method = "OTHER"
	}
	if route == "" {
		route = "unmatched"
	}
	key := method + " " + route
	c.mu.Lock()
	defer c.mu.Unlock()
	if status >= 400 && status < 600 {
		c.status[status-400]++
	}
	if window := c.endpoints[key]; window != nil {
		window.add(max(0, elapsed))
	} else if len(c.endpoints) < statsEndpointLimit {
		if c.endpoints == nil {
			c.endpoints = make(map[string]*statsDurationWindow)
		}
		c.endpoints[key] = &statsDurationWindow{samples: []time.Duration{max(0, elapsed)}}
	}
}

func (c *statsCollector) errors() cursedapi.Record {
	c.mu.Lock()
	counts := c.status
	c.mu.Unlock()

	var clientErrors, serverErrors uint64
	var statuses []int
	for i, count := range counts {
		if i < 100 {
			clientErrors += count
		} else {
			serverErrors += count
		}
		if count != 0 {
			statuses = append(statuses, i)
		}
	}
	slices.SortStableFunc(statuses, func(a, b int) int {
		switch {
		case counts[a] > counts[b]:
			return -1
		case counts[a] < counts[b]:
			return 1
		default:
			return 0
		}
	})
	byType := make(map[string]uint64)
	for _, i := range statuses[:min(10, len(statuses))] {
		byType["HTTP "+strconv.Itoa(400+i)] = counts[i]
	}
	// No dedicated RTSP/ONVIF failure hooks are wired into the Go collector.
	return cursedapi.Record{
		"errors_by_type": byType, "http_4xx": clientErrors, "http_5xx": serverErrors,
		"rtsp_failures": nil, "onvif_failures": nil,
	}
}

func (c *statsCollector) performance() cursedapi.Record {
	c.mu.Lock()
	defer c.mu.Unlock()
	endpoints := make(map[string]cursedapi.Record, len(c.endpoints))
	for key, window := range c.endpoints {
		endpoints[key] = window.summary()
	}
	return cursedapi.Record{"endpoints": endpoints, "snapshots": cursedapi.Record{}}
}

func (c *statsCollector) streams(hls int64) cursedapi.Record {
	// Count measured connections and HLS episodes, not unique people. Uninstrumented
	// protocols are unknown, not zero.
	fmp4 := max(0, c.activeFMP4.Load())
	peers := c.activeWebRTC.Load()
	total := fmp4 + peers + hls
	return cursedapi.Record{
		"active_streams": cursedapi.Record{"hls": hls, "webrtc": peers, "legacy": nil, "fmp4": fmp4, "total": total},
		"total_clients":  total,
	}
}

func (c *statsCollector) system(now time.Time) cursedapi.Record {
	samples := []metrics.Sample{
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/cpu/classes/idle:cpu-seconds"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
	}
	metrics.Read(samples)
	// This is an estimate of Go runtime CPU use relative to its GOMAXPROCS
	// budget over the process lifetime, not a sampled host CPU percentage.
	total, idle := samples[0].Value.Float64(), samples[1].Value.Float64()
	var cpu any // No estimate until the runtime reports a CPU budget.
	if total > 0 {
		cpu = roundStats(min(100, max(0, 100*(1-idle/total))))
	}
	mapped, released := samples[2].Value.Uint64(), samples[3].Value.Uint64()
	// Report estimated runtime-managed physical memory only, not RSS or host
	// memory. Empty maps indicate disk/network metrics are not collected.
	return cursedapi.Record{
		"cpu_percent": cpu,
		"memory":      cursedapi.Record{"used_mb": roundStats(float64(mapped-min(mapped, released)) / (1 << 20))},
		"disk":        cursedapi.Record{}, "network": cursedapi.Record{},
		"uptime_seconds": int64(max(0, now.Sub(c.started)) / time.Second),
	}
}

func roundStats(value float64) float64 { return math.RoundToEven(value*100) / 100 }
