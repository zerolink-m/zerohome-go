package httpapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workersupervisor"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"github.com/zerolink-m/zerohome-go/internal/testmedia"
)

// Synthetic worker: relay already-framed fixtures through real supervisor pipes.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "synthetic-media-relay" && len(os.Args) == 1 {
		_, _ = io.Copy(io.Discard, os.NewFile(4, "descriptor"))
		_, _ = io.Copy(os.NewFile(5, "records"), os.NewFile(3, "fixtures"))
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func TestSupervisedMediaRejectsUnboundPin(t *testing.T) {
	repo := &workerRepo{source: workerTestSource()}
	wrong := repo.source
	wrong.Password += "changed"
	binding, _ := workerpipe.EncodeHeader(42, wrong)
	for _, cleanup := range []error{nil, io.ErrUnexpectedEOF} {
		releases := 0
		supervisor := workersupervisor.Supervisor{
			Launcher: func(context.Context) (*exec.Cmd, error) {
				t.Fatal("launched with an unconfirmed binding")
				return nil, nil
			},
			Pin: func(context.Context) (workersupervisor.Generation, error) {
				return workersupervisor.Generation{
					Binding: binding,
					Feed:    func(context.Context, io.Writer) error { return nil },
					Release: func() error { releases++; return cleanup },
				}, nil
			},
		}
		_, run, err := NewWithAccountsAndSupervisedMediaWorker("", repo, AuthConfig{}, MediaConfig{}, 42, repo.source, supervisor)
		if err != nil {
			t.Fatal(err)
		}
		want := workersupervisor.ErrBinding
		if cleanup != nil {
			want = workersupervisor.ErrCleanup
		}
		if got := run(t.Context()); got != want || releases != 1 {
			t.Fatalf("got %v and %d releases", got, releases)
		}
	}
}

func supervisedGET(t *testing.T, ctx context.Context, h http.Handler, path, token string, flush func()) *cameraStreamRecorder {
	t.Helper()
	r := localHLSTestRequest(http.MethodGet, path, token).WithContext(ctx)
	rr := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: flush}
	h.ServeHTTP(rr, r)
	if bytes.Contains(rr.Body.Bytes(), []byte("never-echo")) || rr.Header().Get("Cache-Control") != "private, no-store" {
		t.Error("unsafe response")
	}
	return rr
}

// ZEROHOME_TEST_FFMPEG=1 GOPROXY=off GOMAXPROCS=2 go test -race -count=1 -run '^TestSupervisedOrdinaryWorker$' ./internal/httpapi
func TestSupervisedOrdinaryWorker(t *testing.T) {
	testmedia.IsolatedWorker(t, "../../cmd/zerohome-media-worker", exerciseSupervisedHTTP)
}

func exerciseSupervisedHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	repo := &workerRepo{source: workerTestSource()}
	binding, _ := workerpipe.EncodeHeader(42, repo.source)
	var h *cliMediaHTTP
	var cmd *exec.Cmd
	var oldAsset string
	var released, verified int
	s := workersupervisor.Supervisor{Launcher: func(context.Context) (*exec.Cmd, error) {
		cmd = exec.Command("/zerohome-media-worker")
		return cmd, nil
	}}
	s.Pin = func(context.Context) (workersupervisor.Generation, error) {
		if released >= 2 {
			return workersupervisor.Generation{}, workersupervisor.ErrBinding
		}
		// Mirror the replacement input so replaying the old MP4 cannot pass.
		data, init, chunks := testmedia.SyntheticMP4(t, ctx, released == 1)
		var published *CLIMediaPipe
		// Hold any later windows until cancellation so HTTP compares against
		// the exact snapshot observed on the validated pipe.
		full := make(chan *stagingpipe.Snapshot)
		return workersupervisor.Generation{Binding: binding,
			Accept: func(attempt context.Context, rec stagingpipe.Record) error {
				if rec.Kind == stagingpipe.HLS && len(rec.Snapshot.Assets) == stagingpipe.MaxAssets {
					select {
					case full <- rec.Snapshot:
					case <-attempt.Done():
					}
				}
				return nil
			},
			Feed: func(attempt context.Context, w io.Writer) error {
				if _, err := w.Write(data); err != nil {
					return err
				}
				// The observer runs just before publication. Keep the feed open
				// until HTTP can see a complete window from this worker.
				var snap *stagingpipe.Snapshot
				select {
				case <-attempt.Done():
					return attempt.Err()
				case snap = <-full:
				}
				for {
					if playlist, _ := h.current(42).hls.Playlist(attempt, 42); playlist == snap.Playlist {
						break
					}
					select {
					case <-attempt.Done():
						return attempt.Err()
					case <-time.After(time.Millisecond):
					}
				}
				published = h.current(42)
				checkWorkerHTTP(t, attempt, h, released, snap, init, chunks, &oldAsset)
				if released == 1 {
					cancel()
				}
				verified++
				return nil // first feed ending triggers a supervised restart
			},
			Release: func() error {
				if !testmedia.Clean(t, cmd) || published == nil || published.stream.ctx.Err() == nil || published.hls.assets != nil || h.current(42) == published {
					return workersupervisor.ErrCleanup
				}
				released++
				return nil
			},
		}, nil
	}
	handler, run, err := NewWithAccountsAndSupervisedMediaWorker("", repo, AuthConfig{}, MediaConfig{}, 42, repo.source, s)
	if err != nil {
		t.Fatal(err)
	}
	h = handler.(*cliMediaHTTP)
	h.server.now = func() time.Time { return localHLSTestNow }
	if err := run(ctx); err != context.Canceled || verified != 2 || released != 2 {
		t.Fatalf("run: %v, verified=%d released=%d", err, verified, released)
	}
}

func checkWorkerHTTP(t *testing.T, attempt context.Context, h *cliMediaHTTP, generation int, snap *stagingpipe.Snapshot, init []byte, chunks [][]byte, oldAsset *string) {
	t.Helper()
	const stream = "/v1/cams/42/stream"
	get := func(path, token string) *cameraStreamRecorder {
		return supervisedGET(t, attempt, h, path, token, nil)
	}
	playlist := get(localHLSTestBase+"playlist.m3u8", localHLSTestSession)
	if playlist.Code != 200 || playlist.Body.String() != snap.Playlist {
		t.Errorf("generation %d: unexpected playlist (%d)", generation, playlist.Code)
	}
	// The global bucket also includes the previous playlist, segment and stream.
	if got, want := playlist.Header().Get("Cursed-Rate-Limit-Remaining"), strconv.Itoa(capacity-1-3*generation); got != want {
		t.Errorf("generation %d: global remaining %q, want %q", generation, got, want)
	}
	asset := snap.Assets[0]
	path := localHLSTestBase + asset.Name
	if rr := get(path, localHLSTestSession); rr.Code != 200 || !bytes.Equal(rr.Body.Bytes(), asset.TS) {
		t.Errorf("generation %d: wrong segment (%d)", generation, rr.Code)
	}
	if generation == 0 {
		*oldAsset = path
	} else if rr := get(*oldAsset, localHLSTestSession); rr.Code != 404 || !bytes.Contains(rr.Body.Bytes(), []byte(`"code":"219"`)) {
		t.Errorf("stale segment: got %d, want segment not found", rr.Code)
	}
	view, stop := context.WithCancel(attempt)
	flushes := 0
	rr := supervisedGET(t, view, h, stream, localHLSTestSession, func() {
		flushes++
		if flushes == 2 {
			stop()
		}
	})
	stop()
	// The HLS and MP4 records can interleave. Replay must contain exactly
	// the generator init and one of its keyframe-aligned fragments.
	fragment, ok := bytes.CutPrefix(rr.Body.Bytes(), init)
	if rr.Code != 200 || !ok || !slices.ContainsFunc(chunks, func(chunk []byte) bool { return bytes.Equal(fragment, chunk) }) {
		t.Errorf("generation %d: wrong MP4 replay (%d, %d flushes)", generation, rr.Code, flushes)
	}
	if generation == 1 {
		// Both authorized streams count toward the same 12-request bucket.
		for range 10 {
			if code := get(stream, "").Code; code < 400 || code == 429 {
				t.Errorf("unexpected auth status %d", code)
			}
		}
		if rr := get(stream, ""); rr.Code != 429 || !bytes.Contains(rr.Body.Bytes(), []byte(`"code":"321"`)) {
			t.Errorf("stream limit reset: got %d", rr.Code)
		}
	}
}

func TestSupervisedMediaRestart(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "synthetic-media-relay")
	if err := os.Symlink(exe, bin); err != nil {
		t.Fatal(err)
	}
	repo := &workerRepo{source: workerTestSource()}
	binding, _ := workerpipe.EncodeHeader(42, repo.source)
	stopFirst, completeSecond := make(chan struct{}), make(chan struct{})
	released, partial := make(chan struct{}, 2), make(chan struct{})
	attempts := 0
	supervisor := workersupervisor.Supervisor{
		Launcher: func(context.Context) (*exec.Cmd, error) { return exec.Command(bin), nil },
		Pin: func(context.Context) (workersupervisor.Generation, error) {
			attempts++
			seq := attempts
			if seq > 2 {
				return workersupervisor.Generation{}, workersupervisor.ErrBinding
			}
			return workersupervisor.Generation{Binding: binding,
				Feed: func(ctx context.Context, w io.Writer) error {
					if _, err := w.Write(binding[:]); err != nil {
						return err
					}
					frames := stagingpipe.NewWriter(w)
					for _, rec := range []stagingpipe.Record{cliPipeInit(), cliPipeFragment(uint32(seq)), cliPipeSnapshot(seq, 1)} {
						if seq == 2 && rec.Kind == stagingpipe.HLS {
							select {
							case <-completeSecond:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						if err := frames.Write(rec); err != nil {
							return err
						}
					}
					if seq == 1 {
						select {
						case <-stopFirst:
							return nil
						case <-ctx.Done():
						}
					}
					<-ctx.Done()
					return ctx.Err()
				},
				Accept: func(_ context.Context, r stagingpipe.Record) error {
					if seq == 2 && r.Kind == stagingpipe.Fragment {
						close(partial)
					}
					return nil
				},
				Release: func() error { released <- struct{}{}; return nil },
			}, nil
		},
	}
	handler, run, err := NewWithAccountsAndSupervisedMediaWorker("", repo, AuthConfig{}, MediaConfig{}, 42, repo.source, supervisor)
	if err != nil {
		t.Fatal(err)
	}
	h := handler.(*cliMediaHTTP)
	h.server.now = func() time.Time { return localHLSTestNow }
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	done := make(chan struct{})
	var result error
	go func() { defer close(done); result = run(ctx) }()
	defer func() { cancel(); <-done }()
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("timed out waiting for generation")
		}
	}
	ready := func() {
		t.Helper()
		for h.current(42).stream.ctx.Err() != nil {
			select {
			case <-done:
				t.Fatalf("early exit: %v", result)
			case <-time.After(time.Millisecond):
			case <-ctx.Done():
				t.Fatal("not ready")
			}
		}
	}
	const stream = "/v1/cams/42/stream"
	const playlist = "/v1/cams/42/hls/playlist.m3u8"
	oldAsset := "/v1/cams/42/hls/" + cliPipeSnapshot(1, 1).Snapshot.Assets[0].Name
	get := func(path, token string, flush func()) *cameraStreamRecorder {
		t.Helper()
		return supervisedGET(t, ctx, h, path, token, flush)
	}
	deny := func(path string) {
		t.Helper()
		if rr := get(path, localHLSTestSession, nil); rr.Code < 400 {
			t.Fatalf("unexpected success %s", path)
		}
	}
	ready()
	old := h.current(42)
	if rr := get(oldAsset, localHLSTestSession, nil); rr.Code != 200 {
		t.Fatal("missing initial asset")
	}
	flushes := 0
	first := get(stream, localHLSTestSession, func() {
		flushes++
		if flushes == 2 {
			close(stopFirst)
		}
	})
	if !bytes.Equal(first.Body.Bytes(), bytes.Join([][]byte{cliPipeInit().MP4, cliPipeFragment(1).MP4}, nil)) {
		t.Fatal("unexpected first stream")
	}
	wait(released)
	for _, path := range []string{playlist, oldAsset, stream} {
		deny(path)
	}
	wait(partial)
	deny(playlist)
	deny(stream)
	if old.stream.ctx.Err() == nil || old.hls.assets != nil {
		t.Fatal("old generation retained")
	}
	close(completeSecond)
	ready()
	if rr := get(playlist, localHLSTestSession, nil); rr.Body.String() != cliPipeSnapshot(2, 1).Snapshot.Playlist {
		t.Fatal("replacement playlist missing")
	}
	deny(oldAsset)
	if rr := get(playlist+"?token="+localHLSTestSession, "", nil); rr.Code < 400 {
		t.Fatal("accepted query session")
	}
	repo.denied = true
	deny(playlist)
	repo.denied = false
	// Three prior stream attempts; the original bucket must still be in use.
	for i := 0; i < 8; i++ {
		if rr := get(stream, "", nil); rr.Code < 400 || rr.Code == 429 {
			t.Fatal("unexpected auth or limit")
		}
	}
	flushes = 0
	second := get(stream, localHLSTestSession, func() {
		flushes++
		if flushes == 2 {
			if rr := get(stream, "", nil); rr.Code != 429 {
				t.Fatal("stream limiter reset")
			}
			repo.source.Password += "changed"
			deny(playlist)
		}
	})
	if !bytes.Equal(second.Body.Bytes(), bytes.Join([][]byte{cliPipeInit().MP4, cliPipeFragment(2).MP4}, nil)) {
		t.Fatal("unexpected replacement stream")
	}
	wait(done)
	wait(released)
	if result != workersupervisor.ErrBinding || attempts != 2 {
		t.Fatalf("unexpected termination: %v, attempts %d", result, attempts)
	}
	repo.source = workerTestSource()
	deny(playlist)
	if run(ctx) != workersupervisor.ErrBinding {
		t.Fatal("reused supervisor")
	}
}

// Both cameras are authorized, so only routing and binding checks separate them.
type multiWorkerRepo struct {
	workerRepo
	sources map[int64]store.CameraStreamSource
}

func (r *multiWorkerRepo) ReadCameraStreamSource(_ context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	if src, ok := r.sources[id]; ok && p.UserID == 5 {
		return src, nil
	}
	return store.CameraStreamSource{}, store.ErrCameraNotFound
}

func TestSupervisedMediaWorkersShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	entered := make(chan int64, 2)
	released := make(chan int64, 2)
	var bindings []SupervisedMediaBinding
	for _, id := range []int64{42, 43} {
		src := workerTestSource()
		src.Path += strconv.FormatInt(id, 10)
		header, _ := workerpipe.EncodeHeader(id, src)
		bindings = append(bindings, SupervisedMediaBinding{id, src, workersupervisor.Supervisor{
			Pin: func(context.Context) (workersupervisor.Generation, error) {
				return workersupervisor.Generation{Binding: header, Feed: func(context.Context, io.Writer) error { return nil }, Release: func() error { released <- id; return nil }}, nil
			},
			Launcher: func(attempt context.Context) (*exec.Cmd, error) {
				entered <- id
				<-attempt.Done()
				return nil, attempt.Err()
			},
		}})
	}
	build := func(bs []SupervisedMediaBinding) (http.Handler, func(context.Context) error, error) {
		return NewWithAccountsAndSupervisedMediaWorkers("", &workerRepo{}, AuthConfig{}, MediaConfig{}, bs)
	}
	for _, invalid := range [][]SupervisedMediaBinding{nil, {bindings[0], bindings[0]}, {bindings[0], {CameraID: 43}}} {
		if h, run, err := build(invalid); err != workersupervisor.ErrBinding || h != nil || run != nil {
			t.Fatal("accepted invalid bindings")
		}
	}
	h, run, err := build(bindings)
	if err != nil {
		t.Fatal(err)
	}
	clear(bindings) // constructor owns an immutable snapshot
	if rr := supervisedGET(t, ctx, h, localHLSTestBase+"playlist.m3u8", localHLSTestSession, nil); rr.Code < 400 || len(entered) != 0 {
		t.Fatal("activated before run")
	}
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("supervisors did not start concurrently")
		}
	}
	if run(ctx) != workersupervisor.ErrBinding {
		t.Fatal("allowed concurrent run")
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled || len(released) != 2 || <-released == <-released {
			t.Fatalf("did not join both releases: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown timed out")
	}
}

func TestSupervisedMediaWorkersRouting(t *testing.T) {
	repo := &multiWorkerRepo{sources: map[int64]store.CameraStreamSource{}}
	var bindings []SupervisedMediaBinding
	for _, id := range []int64{42, 43} {
		src := workerTestSource()
		src.Path += strconv.FormatInt(id, 10)
		repo.sources[id] = src
		header, _ := workerpipe.EncodeHeader(id, src)
		bindings = append(bindings, SupervisedMediaBinding{id, src, workersupervisor.Supervisor{
			Pin: func(context.Context) (workersupervisor.Generation, error) {
				return workersupervisor.Generation{Binding: header, Release: func() error { return nil }}, nil
			},
			Launcher: func(context.Context) (*exec.Cmd, error) { panic("unexpected launch") },
		}})
	}
	handler, _, err := NewWithAccountsAndSupervisedMediaWorkers("", repo, AuthConfig{}, MediaConfig{}, bindings)
	if err != nil {
		t.Fatal(err)
	}
	h := handler.(*cliMediaHTTP)
	h.server.now = func() time.Time { return localHLSTestNow }
	viewers := make(chan struct{}, cliMediaClients)
	// Exercise the supervisor's validated-record callbacks without a child.
	start := func(b SupervisedMediaBinding, seq int) (workersupervisor.Generation, context.Context) {
		ctx, cancel := context.WithCancelCause(t.Context())
		t.Cleanup(func() { cancel(nil) })
		g, err := b.mediaPin(viewers, h.pipes[b.CameraID], cancel)(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range []stagingpipe.Record{cliPipeInit(), cliPipeFragment(uint32(seq))} {
			if err := g.Accept(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		return g, ctx
	}
	publish := func(g workersupervisor.Generation, ctx context.Context, seq int) {
		if err := g.Accept(ctx, cliPipeSnapshot(seq, 1)); err != nil {
			t.Fatal(err)
		}
	}
	a, ca := start(bindings[0], 1)
	publish(a, ca, 1)
	b, cb := start(bindings[1], 2)
	publish(b, cb, 2)
	defer b.Release()
	const left = "/v1/cams/42/"
	const right = "/v1/cams/43/"
	const playlist = "hls/playlist.m3u8"
	get := func(path string) *cameraStreamRecorder {
		return supervisedGET(t, t.Context(), h, path, localHLSTestSession, nil)
	}
	deny := func(path string) {
		t.Helper()
		if rr := get(path); rr.Code < 400 {
			t.Fatalf("served %s", path)
		}
	}
	for i, base := range []string{left, right} {
		rr := get(base + playlist)
		if rr.Body.String() != cliPipeSnapshot(i+1, 1).Snapshot.Playlist || rr.Header().Get("Cursed-Rate-Limit-Remaining") != strconv.Itoa(capacity-1-i) {
			t.Fatalf("wrong playlist or global bucket: %s (%d)", base, rr.Code)
		}
	}
	asset := "hls/" + cliPipeSnapshot(1, 1).Snapshot.Assets[0].Name
	deny(right + asset)
	deny("/v1/cams/042/" + playlist)
	deny("/v1/cams/44/" + playlist)
	old := h.current(42)
	if err := a.Release(); err != nil || old.stream.ctx.Err() == nil || old.hls.assets != nil {
		t.Fatal("old generation retained")
	}
	deny(left + playlist)
	a, ca = start(bindings[0], 3)
	defer a.Release()
	deny(left + "stream")
	if get(right+playlist).Body.String() != cliPipeSnapshot(2, 1).Snapshot.Playlist {
		t.Fatal("restart interrupted peer")
	}
	publish(a, ca, 3)
	deny(left + asset)
	for i, base := range []string{left, right} {
		ctx, cancel := context.WithCancel(t.Context())
		n := 0
		rr := supervisedGET(t, ctx, h, base+"stream", localHLSTestSession, func() {
			n++
			if n == 2 {
				cancel()
			}
		})
		cancel()
		if !bytes.Equal(rr.Body.Bytes(), append(cliPipeInit().MP4, cliPipeFragment(uint32(3-i)).MP4...)) {
			t.Fatalf("wrong replay: %s", base)
		}
	}
	// Identical segment names across cameras must still resolve independently.
	shared := cliPipeSnapshot(3, 1)
	shared.Snapshot.Assets[0].TS[4] = 99
	if err := b.Accept(cb, shared); err != nil {
		t.Fatal(err)
	}
	path := "hls/" + shared.Snapshot.Assets[0].Name
	if !bytes.Equal(get(left+path).Body.Bytes(), cliPipeSnapshot(3, 1).Snapshot.Assets[0].TS) || !bytes.Equal(get(right+path).Body.Bytes(), shared.Snapshot.Assets[0].TS) {
		t.Fatal("shared segment name crossed cameras")
	}
	repo.sources[42] = repo.sources[43]
	deny(left + playlist)
	if !errors.Is(context.Cause(ca), workersupervisor.ErrBinding) || cb.Err() != nil || get(right+playlist).Code != 200 {
		t.Fatal("binding failure not isolated")
	}
	for range 9 {
		if rr := get(left + "stream"); rr.Code < 400 || rr.Code == 429 {
			t.Fatalf("unexpected stream status %d", rr.Code)
		}
	}
	if rr := get(right + "stream"); rr.Code != 429 {
		t.Fatalf("separate stream bucket: %d", rr.Code)
	}
}
