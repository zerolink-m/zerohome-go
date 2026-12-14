package httpapi

import (
	"bytes"
	"context"
	"image"
	"image/jpeg"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/camerasnapshot"
	"github.com/zerolink-m/zerohome-go/internal/media/hls"
	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type rolloverSnapshotRepo struct {
	snapshotRepo
	onRecheck func()
}

func (r *rolloverSnapshotRepo) CheckCameraSnapshot(ctx context.Context, p store.Principal, share, id int64) error {
	err := r.snapshotRepo.CheckCameraSnapshot(ctx, p, share, id)
	if err == nil && r.checks == 2 && r.onRecheck != nil {
		r.onRecheck()
	}
	return err
}

func syntheticCameraFMP4(t *testing.T, ctx context.Context, ffmpeg, duration string) []byte {
	t.Helper()
	cmd := exec.CommandContext(ctx, ffmpeg, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=128x96:rate=10",
		"-t", duration, "-c:v", "libx264", "-threads", "1", "-g", "10", "-preset", "ultrafast",
		"-movflags", "empty_moov+frag_keyframe+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	cmd.Env = []string{"LC_ALL=C"}
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("generate synthetic fMP4: %v", err)
	}

	return data
}

func TestCameraSnapshotFFmpeg(t *testing.T) {
	const ffmpeg = "/usr/bin/ffmpeg"
	for _, path := range []string{ffmpeg, "/usr/bin/prlimit"} {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			t.Skipf("missing %s", path)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	data := syntheticCameraFMP4(t, ctx, ffmpeg, "8")
	loss := make(chan struct{}, 1)
	fed := make(chan uint64, 1)
	run := func(ctx context.Context, hub *ingest.Hub, gen uint64) error {
		if err := hub.Feed(gen, data); err != nil {
			t.Errorf("feed generation %d: %v", gen, err)
			return err
		}
		select {
		case fed <- gen:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-loss:
			return ingest.ErrProcessExit
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	media, err := StartCameraMedia(ctx, 42, run, cameraMediaRetry, hls.ProcessOptions{Binary: ffmpeg, SegmentDuration: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer media.Close()
	waitFeed := func(want uint64) {
		t.Helper()
		select {
		case gen := <-fed:
			if gen != want {
				t.Fatalf("fed generation %d, want %d", gen, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	waitFeed(1)
	repo := &rolloverSnapshotRepo{}
	repo.p = store.Principal{UserID: 5, SessionID: 9}
	h, err := NewWithAccountsAndCameraSnapshots("", repo, AuthConfig{}, MediaConfig{}, media, camerasnapshot.Extract)
	if err != nil {
		t.Fatal(err)
	}
	s := h.(*server)
	s.now = func() time.Time { return localHLSTestNow }
	get := func(token string, status, checks int) {
		t.Helper()
		repo.checks = 0
		w := snapshotRequest(s, snapshotPath, token)
		if w.Code != status || repo.checks != checks {
			t.Fatalf("status=%d checks=%d, want %d and %d", w.Code, repo.checks, status, checks)
		}
		isJPEG := w.Header().Get("Content-Type") == "image/jpeg"
		if status != http.StatusOK {
			if isJPEG || bytes.Contains(w.Body.Bytes(), []byte{0xff, 0xd8}) {
				t.Fatalf("JPEG leaked on status %d", status)
			}
			return
		}
		img, err := jpeg.Decode(w.Body)
		if err != nil || !isJPEG || img.Bounds() != image.Rect(0, 0, 128, 96) {
			t.Fatalf("expected 128x96 JPEG: headers=%v err=%v", w.Header(), err)
		}
	}
	get("", http.StatusUnauthorized, 0)
	repo.accessErr = store.ErrCameraNotFound // disabled camera
	get(localHLSTestSession, http.StatusNotFound, 1)
	repo.accessErr = nil
	get(localHLSTestSession, http.StatusOK, 2)

	// Replace the source after a real JPEG has been decoded but before release.
	repo.onRecheck = func() {
		loss <- struct{}{}
		waitFeed(2)
	}
	get(localHLSTestSession, http.StatusInternalServerError, 2)
	repo.onRecheck = nil
	get(localHLSTestSession, http.StatusOK, 2)
}
