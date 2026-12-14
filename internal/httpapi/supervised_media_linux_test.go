package httpapi

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workersupervisor"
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
		for h.current().stream.ctx.Err() != nil {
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
		r := localHLSTestRequest(http.MethodGet, path, token).WithContext(ctx)
		rr := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: flush}
		h.ServeHTTP(rr, r)
		if strings.Contains(rr.Body.String(), "never-echo") || rr.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatal("unsafe response")
		}
		return rr
	}
	deny := func(path string) {
		t.Helper()
		if rr := get(path, localHLSTestSession, nil); rr.Code < 400 {
			t.Fatalf("unexpected success %s", path)
		}
	}
	ready()
	old := h.current()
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
