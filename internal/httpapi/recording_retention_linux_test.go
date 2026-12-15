package httpapi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var _ retentionPreviewRepository = store.Store{}

const previewPath = "/v1/cams/42/recording-retention/preview"

type previewRepo struct {
	stubSessions
	accountRepository
	root  string
	calls int
}

// Stand in for the database directory check, retaining the real activity and scan paths.
func (r *previewRepo) PreviewRecordingRetention(ctx context.Context, p store.Principal, id int64, now time.Time, age time.Duration, source store.RecordingActivitySource) ([]recording.Metadata, error) {
	r.calls++
	if _, ok := ctx.Deadline(); !ok || p != r.p || id != 42 || age != time.Hour {
		return nil, errors.New("unexpected scope")
	}
	a, err := source(ctx, r.root, id)
	if err != nil {
		return nil, err
	}
	ids, err := a.ActiveIDs(id)
	if err != nil {
		return nil, err
	}
	return recording.RetentionCandidates(ctx, r.root, id, recording.RetentionPolicy{AsOf: now, MaxAge: age, ActiveIDs: ids})
}

func TestRecordingRetentionPreview(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "42")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const local = "20240101T000000Z-AAAAAAAAAAAAAAAAAAAAAAAAAA.mp4"
	const remote = "20240101T000000Z-BBBBBBBBBBBBBBBBBBBBBBBBBB.mp4"
	const idle = "20240101T000000Z-CCCCCCCCCCCCCCCCCCCCCCCCCC.mp4"
	now := time.Date(2025, 1, 1, 1, 0, 0, 0, time.UTC)
	old := now.Add(-24 * time.Hour)
	files := []string{local, remote, idle}
	for _, name := range files {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("clip"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	repo := &previewRepo{root: root, accountRepository: &stubAccounts{}}
	repo.p = store.Principal{UserID: 1, Role: "admin"}
	build := func(media MediaConfig) *server {
		t.Helper()
		h, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, media)
		if err != nil {
			t.Fatal(err)
		}
		s := h.(*server)
		s.now = func() time.Time { return now }
		return s
	}
	media := MediaConfig{RecordingRoot: root}
	checkSessionItemEnvelope(t, motionRequest(build(media), "GET", previewPath, ""), 404, "217")
	snapshot := recording.ActivitySnapshot{CameraID: 42, Serving: []string{}, Creating: []string{remote}}
	var failure error
	external := func(_ context.Context, path string, id int64) (recording.ActivitySnapshot, error) {
		if path != root || id != 42 {
			t.Fatal("wrong scope")
		}
		return snapshot, failure
	}
	for _, bad := range []MediaConfig{
		{RetentionPreview: &RecordingRetentionPreview{MaxAge: time.Hour, External: external}},
		{RecordingRoot: root, RetentionPreview: &RecordingRetentionPreview{MaxAge: time.Hour}},
		{RecordingRoot: root, RetentionPreview: &RecordingRetentionPreview{External: external}},
	} {
		if _, err := NewWithAccountsAndMedia("", repo, AuthConfig{}, bad); err == nil {
			t.Fatal("invalid opt-in accepted")
		}
	}
	media.RetentionPreview = &RecordingRetentionPreview{MaxAge: time.Hour, External: external}
	if _, err := newServerWithAccountsAndMedia("", repo, AuthConfig{}, media); err == nil {
		t.Fatal("staging accepted preview")
	}
	s := build(media)
	checkSessionItemEnvelope(t, motionRequest(s, "POST", previewPath, ""), 404, "217")
	checkSessionItemEnvelope(t, motionRequest(s, "GET", previewPath+"?no-active=true", ""), 422, "269")
	repo.p.Role = "user"
	checkSessionItemEnvelope(t, motionRequest(s, "GET", previewPath, ""), 403, "186")
	repo.p.Role = "admin"
	repo.authErr = store.ErrTokenInvalid
	checkSessionItemEnvelope(t, motionRequest(s, "GET", previewPath, ""), 401, "167")
	repo.authErr = nil
	if repo.calls != 0 {
		t.Fatal("unexpected preview")
	}
	defer s.recordingReaders.begin(dir, local)()
	w := motionRequest(s, "GET", previewPath, "")
	data := checkSessionItemEnvelope(t, w, 200, "000")["data"].(map[string]any)
	rows := data["candidates"].([]any)
	if len(rows) != 1 || rows[0].(map[string]any)["id"] != idle || data["dry_run"] != true || data["before"] != "2025-01-01T00:00:00Z" || data["candidate_bytes"] != float64(4) || data["camera_id"] != float64(42) || w.Header().Get("Cache-Control") != "private, no-store" || strings.Contains(w.Body.String(), root) {
		t.Fatal(w.Body.String())
	}
	unavailable := func() {
		t.Helper()
		w := motionRequest(s, "GET", previewPath, "")
		assertSessionItemJSON(t, checkSessionItemEnvelope(t, w, 500, "332")["data"], `{}`)
		if strings.Contains(w.Body.String(), root) {
			t.Fatal("source error leaked")
		}
	}
	failure = errors.New(root)
	unavailable()
	failure = nil
	snapshot.Serving = nil
	unavailable()
	snapshot.Serving = []string{}
	snapshot.Creating = nil
	unavailable()
	for _, name := range files {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(b) != "clip" {
			t.Fatal("modified recording", name, err)
		}
	}
}
