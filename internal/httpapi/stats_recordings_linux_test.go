package httpapi

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/store"
)

type recordingStatsStub struct {
	statsStub
	root string
	err  error
}

func (r *recordingStatsStub) ReadRecordingStatsCameraIDs(_ context.Context, _ store.Principal, root string) ([]int64, error) {
	r.root = root
	return []int64{1, 2}, r.err
}

func TestRecordingStatsRoute(t *testing.T) {
	repo := &recordingStatsStub{}
	repo.p = store.Principal{UserID: 1, Role: "admin"}
	s, err := newServer("", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/v1/stats/recordings?period=bad&path=ignored"
	checkSessionItemEnvelope(t, statsRequest(s, http.MethodGet, path, "example"), http.StatusNotImplemented, "353")
	root := t.TempDir()
	s.recordingRoot = root
	repo.p.Role = "user"
	checkSessionItemEnvelope(t, statsRequest(s, http.MethodGet, path, ""), http.StatusUnauthorized, "177")
	checkSessionItemEnvelope(t, statsRequest(s, http.MethodGet, path, "example"), http.StatusForbidden, "186")
	if repo.root != "" {
		t.Fatal("queried before opt-in and authorization")
	}
	repo.p.Role = "admin"
	w := statsRequest(s, http.MethodGet, path, "example")
	env := checkSessionItemEnvelope(t, w, http.StatusOK, "000")
	assertSessionItemJSON(t, env["data"], `{"recordings":{"total_recordings":0,"total_size_bytes":0,"total_size_gb":0}}`)
	if err := os.Mkdir(root+"/1", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(root+"/1/video.mp4", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(root+"/1/video.mp4", 1<<27); err != nil {
		t.Fatal(err)
	}
	w = statsRequest(s, http.MethodGet, path, "example")
	env = checkSessionItemEnvelope(t, w, http.StatusOK, "000")
	assertSessionItemJSON(t, env["data"], `{"recordings":{"total_recordings":1,"total_size_bytes":134217728,"total_size_gb":0.12}}`)
	if repo.root != root || w.Header().Get("Cursed-Stats-Scope") != "local" || w.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatalf("unexpected scope: %v", w.Header())
	}
	w = statsRequest(s, http.MethodGet, statsPath+"?path=secret_override&root=secret_override", "example")
	env = checkSessionItemEnvelope(t, w, http.StatusOK, "000")
	assertSessionItemJSON(t, env["data"].(map[string]any)["recordings"], `{"total_recordings":1,"total_size_bytes":134217728,"total_size_gb":0.12}`)
	if repo.root != root || strings.Contains(w.Body.String(), root) || strings.Contains(w.Body.String(), "secret_override") {
		t.Fatalf("unsafe recording path handling: %s", w.Body)
	}
	for _, failure := range []error{errors.New(root), nil} {
		repo.err = failure
		s.recordingRoot = root + "/missing"
		for _, target := range []string{path, statsPath} {
			w = statsRequest(s, http.MethodGet, target, "example")
			env = checkSessionItemEnvelope(t, w, http.StatusInternalServerError, "332")
			assertSessionItemJSON(t, env["data"], `{}`)
			if strings.Contains(w.Body.String(), root) || w.Header().Get("Cursed-Stats-Scope") != "" {
				t.Fatalf("leaked error: %s", w.Body)
			}
		}
	}
}
