package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cursedapi "github.com/zerolink-m/cursedapi-go"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func statsRequest(s http.Handler, method, path, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestStatsRoutes(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	now := start
	repo := &stubSessions{p: store.Principal{UserID: 8, Role: "admin"}}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	now = start.Add(37 * time.Second)
	s.stats.activeFMP4.Add(2)
	request := func(path string) *httptest.ResponseRecorder {
		return statsRequest(s, http.MethodGet, path, "example")
	}
	for _, path := range []string{"system", "streams", "errors", "performance"} {
		t.Run(path, func(t *testing.T) {
			w := request("/v1/stats/" + path + "?period=bad") // Ignored outside aggregate/motion.
			env := checkSessionItemEnvelope(t, w, http.StatusOK, "000")
			data := env["data"].(map[string]any)
			section, ok := data[path].(map[string]any)
			if !ok || len(data) != 1 || w.Header().Get("Cursed-Stats-Scope") != "process" || w.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("unexpected stats response: %s (%v)", w.Body, w.Header())
			}
			switch path {
			case "system":
				cpu, ok := section["cpu_percent"].(float64)
				if _, present := section["cpu_percent"]; !present || (section["cpu_percent"] != nil && !ok) || cpu < 0 || cpu > 100 || section["uptime_seconds"] != float64(37) {
					t.Fatalf("unexpected process stats: %#v", section)
				}
				assertSessionItemJSON(t, section["disk"], `{}`)
				assertSessionItemJSON(t, section["network"], `{}`)
				mem, ok := section["memory"].(map[string]any)
				usedMB, numeric := mem["used_mb"].(float64)
				if !ok || len(mem) != 1 || !numeric || usedMB < 0 {
					t.Fatalf("unexpected runtime memory stats: %#v", section["memory"])
				}
			case "streams":
				assertSessionItemJSON(t, section, `{"active_streams":{"hls":0,"webrtc":0,"legacy":null,"fmp4":2,"total":2},"total_clients":2}`)
			case "errors":
				assertSessionItemJSON(t, section, `{"errors_by_type":{},"http_4xx":0,"http_5xx":0,"rtsp_failures":null,"onvif_failures":null}`)
			case "performance":
				assertSessionItemJSON(t, section["snapshots"], `{}`)
				endpoints := section["endpoints"].(map[string]any)
				assertSessionItemJSON(t, endpoints["GET /v1/stats/system"], `{"count":1,"avg_ms":0,"min_ms":0,"max_ms":0}`)
				if _, present := endpoints["GET /v1/stats/performance"]; present {
					t.Fatal("performance response erroneously included its own sample")
				}
			}
		})
	}
	env := checkSessionItemEnvelope(t, request(statsPath), http.StatusOK, "000")
	for _, key := range []string{"users", "cameras", "motion", "recordings"} {
		if value, present := env["data"].(map[string]any)[key]; !present || value != nil {
			t.Fatalf("expected explicit null for %s: %v", key, env)
		}
	}
	for _, path := range []string{"/cameras", "/recordings", "/motion", "/motion?period=1_2", "/users"} {
		env := checkSessionItemEnvelope(t, request("/v1/stats"+path), http.StatusNotImplemented, "353")
		assertSessionItemJSON(t, env["data"], `{}`)
	}
	for _, tc := range []struct{ path, failure string }{
		{"?period=169", `{"error":"Invalid query parameters","query":{"period":{"error":"out of range","max":168,"value":"169"}}}`},
		{"/motion?period=0", `{"error":"Invalid query parameters","query":{"period":{"error":"out of range","min":1,"value":"0"}}}`},
		{"/motion?period=3.1", `{"error":"Invalid query parameters","query":{"period":{"error":"Input should be a valid integer, unable to parse string as an integer","type":"int","actual_type":"string","value":"3.1"}}}`},
	} {
		env := checkSessionItemEnvelope(t, request("/v1/stats"+tc.path), http.StatusBadRequest, "066")
		assertSessionItemJSON(t, env["error"], tc.failure)
	}
	checkSessionItemEnvelope(t, request("/v1/stats/not-an-endpoint"), http.StatusNotFound, "217")
	w := statsRequest(s, http.MethodPost, "/v1/stats/system", "example")
	checkSessionItemEnvelope(t, w, http.StatusMethodNotAllowed, "226")
	if w.Header().Get("Allow") != "GET, OPTIONS" {
		t.Fatalf("unexpected Allow: %v", w.Header())
	}
	w = request("https://example.com/v1/stats/?period=24")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Cursed-Code") != "055" || w.Header().Get("Location") != "https://example.com/v1/stats?period=24" || w.Body.Len() != 0 {
		t.Fatalf("unexpected trailing slash redirect: %d %v %s", w.Code, w.Header(), w.Body)
	}
}

func TestStatsHLSLiveEpisodes(t *testing.T) {
	// Delivery metrics do not require a database activity writer.
	repo := &localHLSTestRepo{}
	s := localHLSTestServer(t, repo, &localHLSTestService{})
	now := localHLSTestNow
	s.now = func() time.Time { return now }
	share := localHLSTestShare(t, "stream", 42, 1200)
	deliver := func(status int) {
		t.Helper()
		w := httptest.NewRecorder()
		s.ServeHTTP(w, localHLSTestRequest(http.MethodGet, localHLSTestBase+"seg_42.ts?token="+share, ""))
		if w.Code != status {
			t.Fatalf("segment status = %d, want %d", w.Code, status)
		}
	}
	check := func(want string) {
		t.Helper()
		s.sessions = &stubSessions{p: store.Principal{UserID: 8, Role: "admin"}}
		defer func() { s.sessions = repo }()
		w := statsRequest(s, http.MethodGet, statsPath+"/streams", "admin-token")
		env := checkSessionItemEnvelope(t, w, http.StatusOK, "000")
		assertSessionItemJSON(t, env["data"].(map[string]any)["streams"], want)
		w = statsRequest(s, http.MethodGet, statsPath, "admin-token")
		checkSessionItemEnvelope(t, w, http.StatusOK, "000")
		if strings.Contains(w.Body.String(), share) {
			t.Fatal("aggregate stats exposed share credential")
		}
	}
	deliver(200)
	now = now.Add(20 * time.Second)
	deliver(200)
	now = now.Add(hlsWatchIdle - time.Nanosecond)
	repo.shareErr = store.ErrShareNotFound
	deliver(401)
	check(`{"active_streams":{"hls":1,"webrtc":0,"legacy":null,"fmp4":0,"total":1},"total_clients":1}`)
	now = now.Add(time.Nanosecond)
	check(`{"active_streams":{"hls":0,"webrtc":0,"legacy":null,"fmp4":0,"total":0},"total_clients":0}`)
}

func TestStatsAuthAndSharedRateLimit(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	repo := &stubSessions{p: store.Principal{UserID: 8, Role: "user"}}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(path, token string) *httptest.ResponseRecorder {
		return statsRequest(s, http.MethodGet, path, token)
	}
	w := request("/v1/stats/motion?period=bad", "")
	checkSessionItemEnvelope(t, w, http.StatusUnauthorized, "177")
	if w.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("unexpected auth headers: %v", w.Header())
	}
	env := checkSessionItemEnvelope(t, request("/v1/stats/motion?period=bad", "example"), http.StatusForbidden, "186")
	assertSessionItemJSON(t, env["error"], `{"error":"Доступ только для администраторов"}`)
	repo.p.Role = "admin"
	for i := range 18 {
		path := "/v1/stats/errors"
		if i%2 == 0 {
			path = "/v1/stats/streams"
		}
		checkSessionItemEnvelope(t, request(path, "example"), http.StatusOK, "000")
	}
	w = request("/v1/stats/system", "example")
	checkSessionItemEnvelope(t, w, http.StatusTooManyRequests, "321")
	if w.Header().Get("Cursed-Rate-Limit-Limit") != "20" || w.Header().Get("Cursed-Rate-Limit-Policy") != "20;w=60" || w.Header().Get("Retry-After") == "" {
		t.Fatalf("unexpected stats bucket headers: %v", w.Header())
	}
	now = now.Add(3 * time.Second)
	checkSessionItemEnvelope(t, request("/v1/stats/system", "example"), http.StatusOK, "000")
}

type statsStub struct {
	stubSessions
	err   error
	calls []string
	since time.Time
	now   time.Time
}

func (s *statsStub) ReadUserStats(_ context.Context, _ store.Principal, now time.Time) (store.UserStats, error) {
	s.calls = append(s.calls, "users")
	s.now = now
	return store.UserStats{TotalUsers: 9, ActiveSessions: 4, ActiveShares: 3}, s.err
}

func (s *statsStub) ReadCameraStats(context.Context, store.Principal) (store.CameraStats, error) {
	s.calls = append(s.calls, "cameras")
	return store.CameraStats{Total: 7, Enabled: 5, Disabled: 2, ONVIFEnabled: 3, PTZEnabled: 1, RecordingEnabled: 4}, s.err
}

func (s *statsStub) ReadMotionStats(_ context.Context, _ store.Principal, since time.Time) (store.MotionStats, error) {
	s.calls = append(s.calls, "motion")
	s.since = since
	return store.MotionStats{
		TotalEvents: 2, EventsByObject: map[string]int64{"person": 1, "car": 1}, AvgConfidence: 0.826,
		LicensePlatesDetected: 1, TopCameras: []store.MotionCameraStats{{CameraID: 2, Events: 2}},
	}, s.err
}

func TestAggregateStats(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	repo := &statsStub{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(query, token string) *httptest.ResponseRecorder {
		return statsRequest(s, http.MethodGet, statsPath+query, token)
	}
	checkSessionItemEnvelope(t, request("?period=bad", ""), http.StatusUnauthorized, "177")
	checkSessionItemEnvelope(t, request("?period=bad", "example"), http.StatusForbidden, "186")
	repo.p.Role = "admin"
	checkSessionItemEnvelope(t, request("?period=0", "example"), http.StatusBadRequest, "066")
	if len(repo.calls) != 0 {
		t.Fatalf("queries before admin and period checks: %v", repo.calls)
	}
	s.stats.activeFMP4.Add(3)
	s.stats.activeWebRTC.Add(2)
	s.hlsWatchEpisodes.touch(hlsWatchKey{cameraID: 42, viewerID: 7}, s.now)
	for query, hours := range map[string]int{"": 24, "?period=1": 1, "?period=invalid&period=168.0": 168} {
		repo.calls = nil
		w := request(query, "secret_token")
		env := checkSessionItemEnvelope(t, w, http.StatusOK, "000")
		data := env["data"].(map[string]any)
		if len(data) != 8 || w.Header().Get("Cursed-Stats-Scope") != "mixed" || w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), "secret_token") {
			t.Fatalf("unexpected aggregate: %s %v", w.Body, w.Header())
		}
		if strings.Join(repo.calls, ",") != "cameras,motion,users" || repo.now != now || repo.since != now.Add(-time.Duration(hours)*time.Hour) {
			t.Fatalf("unexpected queries: %v %v %v", repo.calls, repo.now, repo.since)
		}
		if data["system"].(map[string]any)["uptime_seconds"] != 0.0 || data["errors"].(map[string]any)["http_4xx"] != 3.0 || data["performance"].(map[string]any)["endpoints"] == nil {
			t.Fatalf("unexpected process data: %v", data)
		}
		assertSessionItemJSON(t, data["streams"], `{"active_streams":{"hls":1,"webrtc":2,"legacy":null,"fmp4":3,"total":6},"total_clients":6}`)
		motion := data["motion"].(map[string]any)
		if motion["period_hours"] != float64(hours) || motion["avg_confidence"] != 0.83 || data["cameras"].(map[string]any)["total"] != 7.0 || data["users"].(map[string]any)["total_users"] != 9.0 || data["recordings"] != nil {
			t.Fatalf("unexpected database or recording data: %v", data)
		}
	}
	repo.err = errors.New("secret_driver_message")
	w := request("", "example")
	env := checkSessionItemEnvelope(t, w, http.StatusInternalServerError, "332")
	assertSessionItemJSON(t, env["data"], `{}`)
	if strings.Contains(w.Body.String(), "secret_driver_message") || w.Header().Get("Cursed-Stats-Scope") != "" {
		t.Fatalf("unexpected error: %s %v", w.Body, w.Header())
	}
}

func TestDatabaseStatsRoutes(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	repo := &statsStub{}
	repo.p = store.Principal{UserID: 8, Role: "user"}
	s, err := newServer("", func() time.Time { return now }, repo)
	if err != nil {
		t.Fatal(err)
	}
	request := func(path, token string) *httptest.ResponseRecorder {
		return statsRequest(s, http.MethodGet, "/v1/stats/"+path, token)
	}
	for _, path := range []string{"users", "cameras", "motion?period=bad"} {
		checkSessionItemEnvelope(t, request(path, ""), http.StatusUnauthorized, "177")
		checkSessionItemEnvelope(t, request(path, "example"), http.StatusForbidden, "186")
	}
	repo.p.Role = "admin"
	checkSessionItemEnvelope(t, request("motion?period=169", "example"), http.StatusBadRequest, "066")
	if len(repo.calls) != 0 {
		t.Fatalf("unexpected queries before authorization or validation: %v", repo.calls)
	}
	for _, tc := range []struct {
		path, want string
	}{
		{"users?period=bad", `{"users":{"total_users":9,"active_sessions":4,"active_shares":3}}`},
		{"cameras", `{"cameras":{"total":7,"enabled":5,"disabled":2,"onvif_enabled":3,"ptz_enabled":1,"recording_enabled":4,"ingest":null}}`},
		{"motion", `{"motion":{"period_hours":24,"total_events":2,"events_by_object":{"person":1,"car":1},"avg_confidence":0.83,"license_plates_detected":1,"top_cameras":[{"cam_id":2,"events":2}]}}`},
		{"motion?period=ignored&period=1_2", `{"motion":{"period_hours":12,"total_events":2,"events_by_object":{"person":1,"car":1},"avg_confidence":0.83,"license_plates_detected":1,"top_cameras":[{"cam_id":2,"events":2}]}}`},
	} {
		w := request(tc.path, "example")
		env := checkSessionItemEnvelope(t, w, http.StatusOK, "000")
		assertSessionItemJSON(t, env["data"], tc.want)
		if w.Header().Get("Cursed-Stats-Scope") != "database" || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("unexpected statistics headers: %v", w.Header())
		}
		if tc.path == "motion" && !repo.since.Equal(now.Add(-24*time.Hour)) {
			t.Fatalf("unexpected default motion cutoff: %v", repo.since)
		}
	}
	if !repo.now.Equal(now) || !repo.since.Equal(now.Add(-12*time.Hour)) {
		t.Fatalf("unexpected repository times: now=%v cutoff=%v", repo.now, repo.since)
	}
	repo.err = errors.New("driver error containing secret_value")
	w := request("motion", "example")
	env := checkSessionItemEnvelope(t, w, http.StatusInternalServerError, "332")
	assertSessionItemJSON(t, env["error"], `{"error":"Internal server error"}`)
	assertSessionItemJSON(t, env["data"], `{}`)
	if strings.Contains(w.Body.String(), "secret_value") || w.Header().Get("Cursed-Stats-Scope") != "" {
		t.Fatalf("unexpected error response: %s (%v)", w.Body, w.Header())
	}
}

func TestStatsCollectorBoundsAndConcurrency(t *testing.T) {
	var c statsCollector
	c.record(http.MethodGet, "/v1/health", 200, 99*time.Second)
	for i := range statsSampleLimit {
		c.record(http.MethodGet, "/v1/health", 200, time.Duration(i+1)*time.Millisecond)
	}
	perf := c.performance()["endpoints"].(map[string]cursedapi.Record)
	summary := perf["GET /v1/health"]
	if summary["count"] != statsSampleLimit || summary["min_ms"] != 1.0 || summary["max_ms"] != 1000.0 || summary["avg_ms"] != 500.5 {
		t.Fatalf("unexpected rolling timing summary: %#v", summary)
	}
	var group sync.WaitGroup
	for i := range 12 {
		group.Go(func() {
			c.record("UNRECOGNIZED", "", 400+i, -time.Nanosecond)
			c.record(http.MethodGet, "/v1/health", 503, time.Millisecond)
			_ = c.errors()
			_ = c.performance()
		})
	}
	group.Wait()
	errs := c.errors()
	byType := errs["errors_by_type"].(map[string]uint64)
	if errs["http_4xx"] != uint64(12) || errs["http_5xx"] != uint64(12) || len(byType) != 10 || byType["HTTP 503"] != 12 {
		t.Fatalf("unexpected bounded error summary: %#v", errs)
	}
	perf = c.performance()["endpoints"].(map[string]cursedapi.Record)
	if perf["OTHER unmatched"]["count"] != 12 || perf["OTHER unmatched"]["min_ms"] != 0.0 {
		t.Fatalf("unexpected unmatched timing summary: %#v", perf)
	}
	for i := range statsEndpointLimit + 1 {
		c.record(http.MethodGet, "template"+strconv.Itoa(i), 200, time.Millisecond)
	}
	if len(c.performance()["endpoints"].(map[string]cursedapi.Record)) != statsEndpointLimit {
		t.Fatal("endpoint timing key limit was not enforced")
	}
}

func TestStatsMiddlewareDoesNotExposeRawPathsOrQuery(t *testing.T) {
	repo := &stubSessions{p: store.Principal{UserID: 8, Role: "admin"}}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	statsRequest(s, http.MethodGet, "/not-a-route/secret_path?token=secret_query", "")
	statsRequest(s, http.MethodGet, "/v1/health?token=secret_query", "")
	w := statsRequest(s, http.MethodGet, "/v1/stats/errors", "example")
	env := checkSessionItemEnvelope(t, w, http.StatusOK, "000")
	assertSessionItemJSON(t, env["data"], `{"errors":{"errors_by_type":{"HTTP 404":1},"http_4xx":1,"http_5xx":0,"rtsp_failures":null,"onvif_failures":null}}`)
	w = statsRequest(s, http.MethodGet, "/v1/stats/performance", "example")
	checkSessionItemEnvelope(t, w, http.StatusOK, "000")
	body := w.Body.String()
	if !strings.Contains(body, `"GET unmatched"`) || !strings.Contains(body, `"GET /v1/health"`) || strings.Contains(body, "secret_") {
		t.Fatalf("unexpected path labels: %s", body)
	}
}
