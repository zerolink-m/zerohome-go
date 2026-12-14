package httpapi

import (
	"context"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/recorder"
	"github.com/zerolink-m/zerohome-go/internal/media/recording"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

func configureRecordingReaders(t *testing.T, s *server, root string) {
	t.Helper()
	media, err := (MediaConfig{RecordingRoot: root}).Resolve()
	if err != nil {
		t.Fatal(err)
	}
	s.recordingRoot, s.recordingReaders = media.RecordingRoot, media.RecordingReaders
}

func TestRecordingReaderSource(t *testing.T) {
	root := t.TempDir()
	media, err := (MediaConfig{RecordingRoot: root + "/."}).Resolve()
	if err != nil {
		t.Fatal(err)
	}
	r := media.RecordingReaders
	if again, err := media.Resolve(); err != nil || again.RecordingReaders != r {
		t.Fatal("lost shared readers")
	}
	media.RecordingRoot = t.TempDir()
	if _, err := media.Resolve(); err == nil {
		t.Fatal("accepted different root")
	}
	dir := filepath.Join(root, "42")
	end := r.begin(dir, "local.mp4")
	defer end()
	external := recording.ActivitySnapshot{CameraID: 42, Serving: []string{"other.mp4"}, Creating: []string{"writing.mp4"}}
	source := r.ActivitySource(func(ctx context.Context, path string, id int64) (recording.ActivitySnapshot, error) {
		if path != root || id != 42 {
			t.Fatal("wrong scope")
		}
		return external, nil
	})
	got, err := source(t.Context(), root, 42)
	if err != nil || !slices.Equal(got.Serving, []string{"local.mp4", "other.mp4"}) || !slices.Equal(got.Creating, external.Creating) {
		t.Fatalf("%+v: %v", got, err)
	}
	got.Serving[1], got.Creating[0] = "changed", "changed"
	if external.Serving[0] != "other.mp4" || external.Creating[0] != "writing.mp4" {
		t.Fatal("aliased external snapshot")
	}
	if _, err := source(t.Context(), media.RecordingRoot, 42); !errors.Is(err, recording.ErrRetentionPolicy) {
		t.Fatal(err)
	}
	if _, err := r.ActivitySource(nil)(t.Context(), root, 42); !errors.Is(err, recording.ErrRetentionPolicy) {
		t.Fatal(err)
	}
	for _, bad := range []recording.ActivitySnapshot{
		{CameraID: 42, Creating: []string{}}, {CameraID: 42, Serving: []string{}}, {CameraID: 43, Serving: []string{}, Creating: []string{}},
	} {
		external = bad
		if _, err := source(t.Context(), root, 42); !errors.Is(err, recording.ErrRetentionPolicy) {
			t.Fatal(err)
		}
	}
	external = recording.ActivitySnapshot{CameraID: 42, Serving: make([]string, 1024), Creating: []string{}}
	if _, err := source(t.Context(), root, 42); !errors.Is(err, recording.ErrRetentionLimit) {
		t.Fatal(err)
	}
}

type recordingWriteHook struct {
	*httptest.ResponseRecorder
	write func([]byte) (int, error)
}

func (w recordingWriteHook) Write(p []byte) (int, error) { return w.write(p) }

func TestRecordingReadersHTTP(t *testing.T) {
	root := t.TempDir()
	media, err := (MediaConfig{RecordingRoot: root}).Resolve()
	if err != nil {
		t.Fatal(err)
	}
	repo := struct {
		*recordingFileTestRepo
		accountRepository
	}{&recordingFileTestRepo{dir: filepath.Join(root, "42"), stubSessions: stubSessions{p: store.Principal{UserID: 5, Role: "user"}}}, &stubAccounts{}}
	s, err := NewWithAccountsAndMedia("test", repo, AuthConfig{}, media)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(repo.dir, 0700); err != nil {
		t.Fatal(err)
	}
	const name = "20240101T000000Z-AAAAAAAAAAAAAAAAAAAAAAAAAA.mp4"
	const url = "/v1/cams/42/recordings/" + name
	path := filepath.Join(repo.dir, name)
	if err := os.WriteFile(path, make([]byte, 128<<10), 0600); err != nil {
		t.Fatal(err)
	}
	source := media.RecordingReaders.ActivitySource(func(_ context.Context, _ string, id int64) (recording.ActivitySnapshot, error) {
		return recording.ActivitySnapshot{CameraID: id, Serving: []string{}, Creating: []string{}}, nil
	})
	check := func(active bool) {
		t.Helper()
		a, err := source(t.Context(), root, 42)
		if err != nil {
			t.Fatal(err)
		}
		ids, err := a.ActiveIDs(42)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := recording.RetentionCandidates(t.Context(), root, 42, recording.RetentionPolicy{AsOf: time.Now().Add(24 * time.Hour), MaxAge: time.Hour, ActiveIDs: ids})
		if err != nil || active && (!slices.Equal(ids, []string{name}) || len(rows) != 0) || !active && (len(ids) != 0 || len(rows) != 1) {
			t.Fatalf("active=%v ids=%v rows=%v err=%v", active, ids, rows, err)
		}
		other, err := source(t.Context(), root, 43)
		if err != nil || len(other.Serving) != 0 {
			t.Fatal(other, err)
		}
	}
	request := func(ctx context.Context, path string) *http.Request {
		r := httptest.NewRequestWithContext(ctx, "GET", path, nil)
		r.Header.Set("Authorization", snapshotBearer)
		r.Header.Set("User-Agent", "fixture-UA")
		return r
	}
	check(false)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := httptest.NewRecorder()
	entered, done := make(chan struct{}), make(chan struct{})
	writes := 0
	download := request(ctx, url+"/file")
	go func() {
		defer close(done)
		s.ServeHTTP(recordingWriteHook{first, func(p []byte) (int, error) {
			writes++
			if writes == 1 {
				close(entered)
				<-ctx.Done()
			}
			return first.Write(p)
		}}, download)
	}()
	defer func() { cancel(); <-done }()
	select {
	case <-entered:
	case <-done:
		t.Fatal("download ended before first write")
	}
	check(true)
	partial := request(t.Context(), url+"/file")
	partial.Header.Set("Range", "bytes=1-3")
	second := httptest.NewRecorder()
	s.ServeHTTP(recordingWriteHook{second, func(b []byte) (int, error) {
		check(true)
		return 0, io.ErrClosedPipe
	}}, partial)
	if second.Code != 206 {
		t.Fatal(second.Code)
	}
	check(true)
	cancel()
	<-done
	if first.Code != 200 || writes != 1 || first.Body.Len() >= 128<<10 {
		t.Fatal(first.Code, writes, first.Body.Len())
	}
	check(false)
	success := httptest.NewRecorder()
	s.ServeHTTP(recordingWriteHook{success, func(b []byte) (int, error) {
		check(true)
		return success.Write(b)
	}}, partial.Clone(t.Context()))
	if success.Code != 206 || success.Body.Len() != 3 {
		t.Fatal(success.Code, success.Body.Len())
	}
	check(false)
	for _, path := range []string{url + "missing.mp4/file", url + "missing.mp4/snapshot"} {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, request(t.Context(), path))
		if w.Code != 404 {
			t.Fatal(w.Code)
		}
		check(false)
	}
	// Block a synthetic probe after it reads the inherited recording descriptor.
	tools := t.TempDir()
	probe := "#!/bin/sh\n/bin/dd bs=1 count=1 of=\"$0.ready\" 2>/dev/null || exit 1\nexec /bin/sleep 30\n"
	if err := os.WriteFile(filepath.Join(tools, "ffprobe"), []byte(probe), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", tools)
	probeCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	probeDone := make(chan struct{})
	r := request(probeCtx, url+"/snapshot")
	go func() { defer close(probeDone); s.ServeHTTP(httptest.NewRecorder(), r) }()
	defer func() { stop(); <-probeDone }()
	for {
		if info, err := os.Stat(filepath.Join(tools, "ffprobe.ready")); err == nil && info.Size() == 1 {
			break
		}
		select {
		case <-probeDone:
			t.Fatal("probe exited before reading")
		case <-probeCtx.Done():
			t.Fatal(probeCtx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	check(true)
	stop()
	<-probeDone
	check(false)

	// Synthetic tools exercise the success path without a codec dependency.
	if err := os.WriteFile(filepath.Join(tools, "ffprobe"), []byte("#!/bin/sh\nprintf '2\\n'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tools, "ffmpeg"), []byte("#!/bin/sh\nexec /bin/cat \"$0.jpg\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	img, err := os.Create(filepath.Join(tools, "ffmpeg.jpg"))
	if err != nil {
		t.Fatal(err)
	}
	if err := jpeg.Encode(img, image.NewGray(image.Rect(0, 0, 2, 2)), nil); err != nil {
		t.Fatal(err)
	}
	if err := img.Close(); err != nil {
		t.Fatal(err)
	}
	snapshot := httptest.NewRecorder()
	s.ServeHTTP(recordingWriteHook{snapshot, func(b []byte) (int, error) {
		check(true)
		return snapshot.Write(b)
	}}, request(t.Context(), url+"/snapshot"))
	if snapshot.Code != 200 || snapshot.Header().Get("Content-Type") != "image/jpeg" {
		t.Fatal(snapshot.Code, snapshot.Header())
	}
	check(false)
}

func TestRecordingReaderSourceConcurrentAnonymousOutputs(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "42")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	media, err := (MediaConfig{RecordingRoot: root}).Resolve()
	if err != nil {
		t.Fatal(err)
	}
	defer media.RecordingReaders.begin(dir, "download.mp4")()
	external := func(_ context.Context, _ string, id int64) (recording.ActivitySnapshot, error) {
		return recording.ActivitySnapshot{CameraID: id, Serving: []string{}, Creating: []string{"external.mp4"}}, nil
	}
	source := media.RecordingReaders.ActivitySource(external)
	other, err := (MediaConfig{RecordingRoot: t.TempDir()}).Resolve()
	if err != nil {
		t.Fatal(err)
	}
	tools := t.TempDir()
	script := "#!/bin/sh\nprintf partial\n: > \"$0.$$.ready\"\nexec /bin/sleep 30\n"
	if err := os.WriteFile(filepath.Join(tools, "ffmpeg"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", tools)
	var clip []byte
	for _, box := range []string{"ftyp", "moov", "moof", "mdat"} {
		clip = append(clip, "\x00\x00\x00\x10"+box+"12345678"...)
	}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	start := func() func() {
		run, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		var result error
		go func() { defer close(done); _, result = recorder.Record(run, root, 42, clip) }()
		t.Cleanup(func() { cancel(); <-done })
		return func() {
			cancel()
			<-done
			if !errors.Is(result, context.Canceled) {
				t.Fatal(result)
			}
		}
	}
	first, second := start(), start()
	for {
		entries, err := os.ReadDir(tools)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("anonymous outputs did not start")
		case <-time.After(5 * time.Millisecond):
		}
	}
	blocked := func() {
		t.Helper()
		a, err := source(ctx, root, 42)
		if !errors.Is(err, recording.ErrRetentionPolicy) || a.CameraID != 0 || a.Serving != nil || a.Creating != nil {
			t.Fatalf("partial activity: %+v %v", a, err)
		}
	}
	blocked()
	if a, err := source(ctx, root, 43); err != nil || len(a.Serving) != 0 {
		t.Fatal(a, err)
	}
	if a, err := other.RecordingReaders.ActivitySource(external)(ctx, other.RecordingRoot, 42); err != nil || len(a.Serving) != 0 {
		t.Fatal(a, err)
	}
	first()
	blocked()
	second()
	a, err := source(ctx, root, 42)
	if err != nil || !slices.Equal(a.Serving, []string{"download.mp4"}) || !slices.Equal(a.Creating, []string{"external.mp4"}) {
		t.Fatal(a, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
}
