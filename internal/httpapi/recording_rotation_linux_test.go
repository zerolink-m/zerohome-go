package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func TestFFmpegRotatedRecordingHTTP(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 to test with FFmpeg and ffprobe")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	dir := filepath.Join(root, "42")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	owner := store.Principal{UserID: 5, Role: "user"}
	repo := &recordingFileTestRepo{stubSessions: stubSessions{p: owner}, dir: dir}
	s, err := newServer("test", time.Now, repo)
	if err != nil {
		t.Fatal(err)
	}
	configureRecordingReaders(t, s, root)
	get := func(camera, suffix, byteRange string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/cams/"+camera+"/recordings"+suffix, nil)
		r.Header.Set("Authorization", "Bearer "+recordingTestBearer)
		r.Header.Set("User-Agent", "fixture-UA")
		if byteRange != "" {
			r.Header.Set("Range", byteRange)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w
	}

	// No trailer: dropping the last byte leaves two complete GOPs and a
	// truncated third mdat. Only the complete GOPs may survive generation EOF.
	media := syntheticCameraFMP4(t, ctx, "ffmpeg", "3")
	if len(media) == 0 {
		t.Fatal("empty synthetic stream")
	}
	hub := ingest.New(0, 0)
	gen := hub.Reset(nil)
	feed := make(chan error, 1)
	go func() {
		for hub.Viewers() == 0 {
			select {
			case <-ctx.Done():
				feed <- ctx.Err()
				return
			case <-time.After(time.Millisecond):
			}
		}
		err := hub.Feed(gen, media[:len(media)-1])
		hub.Reset(err)
		feed <- err
	}()
	ids, err := recorder.RecordGeneration(ctx, root, 42, hub, gen, recorder.Rotation{
		TargetDuration: time.Second, MaxBytes: recorder.MaxInputBytes, MaxClips: 4,
	})
	if err != nil || len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("rotation = %v, %v", ids, err)
	}
	if err := <-feed; err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != len(ids) {
		t.Fatalf("unexpected publication: %v, %v", entries, err)
	}
	list := checkSessionItemEnvelope(t, get("42", "", ""), 200, "000")["data"].(map[string]any)
	rows := list["recordings"].([]any)
	if len(rows) != len(ids) || repo.principal != owner {
		t.Fatalf("owner listing = %v, principal = %v", rows, repo.principal)
	}
	var discovered []string
	for _, row := range rows {
		discovered = append(discovered, row.(map[string]any)["id"].(string))
	}
	snapshot := func(id, query string) []byte {
		t.Helper()
		w := get("42", "/"+id+"/snapshot"+query, "")
		if w.Code != 200 || w.Header().Get("Content-Type") != "image/jpeg" || w.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("snapshot %s%s: %d %v", id, query, w.Code, w.Header())
		}
		img, err := jpeg.Decode(bytes.NewReader(w.Body.Bytes()))
		if err != nil {
			t.Fatalf("decode snapshot %s%s: %v", id, query, err)
		}
		if bounds := img.Bounds(); bounds.Dx() != 128 || bounds.Dy() != 96 {
			t.Fatalf("snapshot %s%s: unexpected bounds %v", id, query, bounds)
		}
		return w.Body.Bytes()
	}
	var previous []byte
	for _, id := range ids {
		if !slices.Contains(discovered, id) {
			t.Fatalf("missing %s in %v", id, discovered)
		}
		clip, err := os.ReadFile(filepath.Join(dir, id))
		if err != nil || len(clip) < 128 {
			t.Fatalf("clip size = %d, %v", len(clip), err)
		}
		detail := checkSessionItemEnvelope(t, get("42", "/"+id, ""), 200, "000")["data"].(map[string]any)["recording"].(map[string]any)
		if detail["id"] != id || detail["size_bytes"] != float64(len(clip)) || detail["format"] != "mp4" {
			t.Fatalf("unexpected metadata: %v", detail)
		}
		path := "/" + id + "/file"
		partial := get("42", path, "bytes=32-127")
		if partial.Code != 206 || partial.Header().Get("Content-Range") != fmt.Sprintf("bytes 32-127/%d", len(clip)) ||
			partial.Header().Get("Content-Length") != "96" || !bytes.Equal(partial.Body.Bytes(), clip[32:128]) {
			t.Fatalf("range response: %d %v (%d bytes)", partial.Code, partial.Header(), partial.Body.Len())
		}
		full := get("42", path, "")
		if full.Code != 200 || !bytes.Equal(full.Body.Bytes(), clip) {
			t.Fatalf("full response: %d (%d bytes)", full.Code, full.Body.Len())
		}
		cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-xerror", "-abort_on", "empty_output_stream",
			"-protocol_whitelist", "pipe", "-f", "mov", "-i", "pipe:0", "-map", "0:v:0", "-f", "null", "-")
		cmd.Env = []string{"LC_ALL=C"}
		cmd.Stdin = full.Body
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("decode served %s: %v: %s", id, err, out)
		}

		// Each GOP has ten frames at 10 fps. Verify that the default one-second
		// seek is at EOF, then compare the fallback with an explicit first frame.
		probe := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "pipe", "-f", "mov",
			"-select_streams", "v:0", "-show_entries", "stream=start_time,duration", "-of", "csv=p=0", "pipe:0")
		probe.Env = []string{"LC_ALL=C"}
		probe.Stdin = bytes.NewReader(clip)
		if out, err := probe.CombinedOutput(); err != nil || string(out) != "0.000000,1.000000\n" {
			t.Fatalf("expected one-second clip %s starting at zero: %v, %q", id, err, out)
		}
		got := snapshot(id, "")
		if !bytes.Equal(got, snapshot(id, "?at=0")) {
			t.Fatalf("default snapshot did not fall back to frame zero for %s", id)
		}
		if bytes.Equal(got, previous) {
			t.Fatal("distinct rotated clips served identical snapshots")
		}
		previous = got
	}
	checkDenied := func(camera string) {
		t.Helper()
		for _, id := range ids {
			w := get(camera, "/"+id+"/snapshot", "")
			checkSessionItemEnvelope(t, w, 404, "215")
		}
		for _, suffix := range []string{"", "/" + ids[0], "/" + ids[0] + "/file"} {
			w := get(camera, suffix, "bytes=32-127")
			checkSessionItemEnvelope(t, w, 404, "215")
		}
	}
	// The repository still returns camera 42's real directory for 43.
	checkDenied("43")
	// A different authenticated user has no grant for camera 42.
	repo.p = store.Principal{UserID: 6, Role: "user"}
	repo.dirErr = store.ErrCameraNotFound
	checkDenied("42")
	if repo.principal != repo.p {
		t.Fatal("foreign principal did not reach camera authorization")
	}
}
