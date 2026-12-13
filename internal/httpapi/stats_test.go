package httpapi

import (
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
				if !ok || cpu < 0 || cpu > 100 || section["uptime_seconds"] != float64(37) {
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
				assertSessionItemJSON(t, section, `{"active_streams":{"hls":0,"webrtc":0,"legacy":0,"fmp4":2,"total":2},"total_clients":2}`)
			case "errors":
				assertSessionItemJSON(t, section, `{"errors_by_type":{},"http_4xx":0,"http_5xx":0,"rtsp_failures":0,"onvif_failures":0}`)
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
	for _, path := range []string{"", "?period=1", "?period=invalid&period=168.0", "/cameras", "/recordings", "/motion", "/motion?period=1_2", "/users"} {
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
	if w.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("unexpected Allow: %v", w.Header())
	}
	w = request("https://example.com/v1/stats/?period=24")
	if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Cursed-Code") != "055" || w.Header().Get("Location") != "https://example.com/v1/stats?period=24" || w.Body.Len() != 0 {
		t.Fatalf("unexpected trailing slash redirect: %d %v %s", w.Code, w.Header(), w.Body)
	}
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
	assertSessionItemJSON(t, env["data"], `{"errors":{"errors_by_type":{"HTTP 404":1},"http_4xx":1,"http_5xx":0,"rtsp_failures":0,"onvif_failures":0}}`)
	w = statsRequest(s, http.MethodGet, "/v1/stats/performance", "example")
	checkSessionItemEnvelope(t, w, http.StatusOK, "000")
	body := w.Body.String()
	if !strings.Contains(body, `"GET unmatched"`) || !strings.Contains(body, `"GET /v1/health"`) || strings.Contains(body, "secret_") {
		t.Fatalf("unexpected path labels: %s", body)
	}
}
