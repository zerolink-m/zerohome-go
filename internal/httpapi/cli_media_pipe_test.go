//go:build linux && staging_media

package httpapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

func cliPipeBox(kind string, pieces ...[]byte) []byte {
	b := append(make([]byte, 4), kind...)
	for _, p := range pieces {
		b = append(b, p...)
	}
	binary.BigEndian.PutUint32(b, uint32(len(b)))
	return b
}

func cliPipeInit() stagingpipe.Record {
	box := cliPipeBox
	ftyp := box("ftyp", []byte("iso5\x00\x00\x00\x00"))
	movie := box("moov", box("mvhd", make([]byte, 100)),
		box("trak", box("tkhd", make([]byte, 4)), box("mdia", box("mdhd", []byte{0}), box("hdlr", []byte{0}), box("minf", []byte{0}))),
		box("mvex", box("trex", make([]byte, 24))))
	return stagingpipe.Record{Kind: stagingpipe.Init, MP4: append(ftyp, movie...)}
}

func cliPipeFragment(seq uint32) stagingpipe.Record {
	box := cliPipeBox
	mfhd := binary.BigEndian.AppendUint32(make([]byte, 4), seq)
	frag := box("moof", box("mfhd", mfhd), box("traf", box("tfhd", []byte{0, 2, 0, 0, 0, 0, 0, 1}),
		box("tfdt", make([]byte, 8)), box("trun", []byte{0, 0, 0, 0, 0, 0, 0, 1})))
	return stagingpipe.Record{Kind: stagingpipe.Fragment, MP4: append(frag, box("mdat", []byte{1, 2, 3})...)}
}

func cliPipeSnapshot(first, count int) stagingpipe.Record {
	var p strings.Builder
	fmt.Fprintf(&p, "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:%d\n", first)
	snap := &stagingpipe.Snapshot{}
	for seq := first + count - 1; seq >= first; seq-- {
		// Use reverse asset order, unlike the playlist, to test retention order.
		name := fmt.Sprintf("seg_%d_ABCDEFGHIJKLMNOPQRSTUVWXYZ-0.ts", seq)
		ts := make([]byte, 188)
		copy(ts, []byte{0x47, 0x40, 0x30, 0x10, byte(seq)})
		snap.Assets = append(snap.Assets, stagingpipe.Asset{Name: name, TS: ts})
	}
	for i := len(snap.Assets) - 1; i >= 0; i-- {
		fmt.Fprintf(&p, "#EXTINF:2.000000,\n%s\n", snap.Assets[i].Name)
	}
	snap.Playlist = p.String()
	return stagingpipe.Record{Kind: stagingpipe.HLS, Snapshot: snap}
}

func cliPipeFixture(t *testing.T, opts stagingpipe.ReceiveOptions) (*CLIMediaPipe, *os.File, func(...stagingpipe.Record)) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	m := receiveCLIMediaPipe(t.Context(), 42, r, opts)
	t.Cleanup(m.Close)
	writer, err := stagingpipe.NewPipeWriter(t.Context(), w, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return m, w, func(records ...stagingpipe.Record) {
		t.Helper()
		for _, rec := range records {
			if err := writer.Write(rec); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func cliPipeWait(t *testing.T, m *CLIMediaPipe) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := m.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCLIMediaPipeTerminal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ready bool
		want  error
	}{
		{"bad preamble", false, stagingpipe.ErrVersion},
		{"readiness stall", false, stagingpipe.ErrReadyTimeout},
		{"EOF", true, io.EOF},
		{"truncated frame", true, io.ErrUnexpectedEOF},
		{"oversized frame", true, stagingpipe.ErrSize},
		{"fragment stall", true, stagingpipe.ErrFragmentStall},
		{"HLS stall", true, stagingpipe.ErrHLSStall},
		{"close", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := stagingpipe.ReceiveOptions{ReadyTimeout: time.Second, FragmentTimeout: time.Second, HLSTimeout: time.Second}
			switch tc.want {
			case stagingpipe.ErrFragmentStall:
				opts.FragmentTimeout = 100 * time.Millisecond
			case stagingpipe.ErrHLSStall:
				opts.HLSTimeout = 100 * time.Millisecond
			case stagingpipe.ErrReadyTimeout:
				opts.ReadyTimeout = 100 * time.Millisecond
			}
			m, w, send := cliPipeFixture(t, opts)
			var opened localHLSSegment
			if tc.ready {
				snap := cliPipeSnapshot(0, 1)
				send(cliPipeInit(), cliPipeFragment(1), snap)
				cliPipeWait(t, m)
				var err error
				opened, err = m.hls.OpenSegment(t.Context(), 42, snap.Snapshot.Assets[0].Name)
				if err != nil {
					t.Fatal(err)
				}
				defer opened.File.Close()
			}
			switch tc.name {
			case "bad preamble":
				_, _ = w.Write(bytes.Repeat([]byte("x"), len(stagingpipe.Preamble)))
			case "readiness stall":
				send(cliPipeInit(), cliPipeFragment(1)) // no HLS
			case "truncated frame":
				_, _ = w.Write([]byte{byte(stagingpipe.Fragment), 0})
				_ = w.Close()
			case "oversized frame":
				header := binary.BigEndian.AppendUint32([]byte{byte(stagingpipe.HLS)}, stagingpipe.MaxSnapshotBytes+1)
				if _, err := w.Write(header); err != nil {
					t.Fatal(err)
				}
			case "EOF":
				_ = w.Close()
			case "close":
				m.Close()
			}
			select {
			case <-m.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("receiver failed to terminate")
			}
			if err := m.Err(); !errors.Is(err, tc.want) {
				t.Fatalf("terminal error %v, want %v", err, tc.want)
			}
			if err := m.WaitReady(t.Context()); err == nil {
				t.Fatal("stopped pipe reported ready")
			}
			if m.hls.playlist != "" || len(m.hls.assets) != 0 {
				t.Fatal("stopped pipe retained HLS")
			}
			if _, ok := m.stream.hub.SubscribeGeneration(m.stream.generation); ok {
				t.Fatal("stopped pipe retained the hub generation")
			}
			if opened.File != nil {
				if n, err := opened.File.ReadAt(make([]byte, 1), 0); n != 0 || !errors.Is(err, context.Canceled) {
					t.Fatalf("opened asset not invalidated: %d %v", n, err)
				}
			}
		})
	}
}

func TestCLIMediaPipeRetention(t *testing.T) {
	m, _, send := cliPipeFixture(t, stagingpipe.ReceiveOptions{})
	send(cliPipeInit(), cliPipeFragment(1), cliPipeSnapshot(0, 1))
	cliPipeWait(t, m)
	for first := range 5 {
		snap := cliPipeSnapshot(first, 3)
		if first == 4 {
			snap.Snapshot.Playlist = strings.ReplaceAll(snap.Snapshot.Playlist, "\n", "\r\n")
		}
		send(snap)
	}
	deadline := time.Now().Add(time.Second)
	for {
		p, err := m.hls.Playlist(t.Context(), 42)
		if err == nil && strings.Contains(p, "seg_6_") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("final snapshot not published")
		}
		time.Sleep(time.Millisecond)
	}
	for seq := range 8 {
		name := cliPipeSnapshot(seq, 1).Snapshot.Assets[0].Name
		got, err := m.hls.OpenSegment(t.Context(), 42, name)
		if seq < 2 || seq > 6 {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("unexpected result for evicted or unannounced asset %d: %v", seq, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		b := make([]byte, 1)
		_, err = got.File.ReadAt(b, 4)
		_ = got.File.Close()
		if err != nil || b[0] != byte(seq) {
			t.Fatalf("wrong retained asset %d: %x %v", seq, b, err)
		}
	}
}

type cliPipeRouteRepo struct {
	stagingRouteRepo
	shareCalls int
}

func (r *cliPipeRouteRepo) AuthenticateRequest(ctx context.Context, token, ua string, now time.Time) (store.Principal, error) {
	if token != localHLSTestSession {
		return store.Principal{}, store.ErrTokenInvalid
	}
	if ua != "fixture-UA" {
		return store.Principal{}, store.ErrUserAgentMismatch
	}
	return r.stubSessions.AuthenticateRequest(ctx, token, ua, now)
}

func (r *cliPipeRouteRepo) CheckShareAccess(context.Context, int64, store.ShareScope) error {
	r.shareCalls++
	return nil
}

func TestCLIMediaPipeHTTP(t *testing.T) {
	m, w, send := cliPipeFixture(t, stagingpipe.ReceiveOptions{})
	init, frag, snap := cliPipeInit(), cliPipeFragment(1), cliPipeSnapshot(0, 1)
	repo := &cliPipeRouteRepo{stagingRouteRepo: stagingRouteRepo{stubAccounts: stubAccounts{stubSessions: stubSessions{p: store.Principal{UserID: 5}}}}}
	handler, err := NewWithAccountsAndCLIMediaPipe("", repo, AuthConfig{ShareSecret: shareAccessTestSecret}, MediaConfig{}, m)
	if err != nil {
		t.Fatal(err)
	}
	h := handler.(*cliMediaHTTP)
	if h.streamLifetime != 15*time.Second || cap(h.hlsClients) != 8 || cap(m.stream.viewers) != 8 {
		t.Fatal("unexpected media request budgets")
	}
	// Exercise the absolute response cap without waiting 15 seconds.
	h.streamLifetime = 100 * time.Millisecond
	const stream = "/v1/cams/42/stream"
	const playlist = "/v1/cams/42/hls/playlist.m3u8"
	asset := snap.Snapshot.Assets[0]
	segment := "/v1/cams/42/hls/" + asset.Name
	do := func(path, token, byteRange string) *cameraStreamRecorder {
		t.Helper()
		r := localHLSTestRequest(http.MethodGet, path, token)
		r.Header.Set("Range", byteRange)
		resp := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(resp, r)
		if resp.Header().Get("Cache-Control") != "private, no-store" {
			t.Fatalf("%s: cache policy %q", path, resp.Header().Get("Cache-Control"))
		}
		return resp
	}
	check := func(path, token, byteRange string, status int, contentType string, data []byte) {
		t.Helper()
		resp := do(path, token, byteRange)
		if resp.Code != status || data != nil && !bytes.Equal(resp.Body.Bytes(), data) || contentType != "" && resp.Header().Get("Content-Type") != contentType || strings.Contains(resp.Body.String(), "never-echo") {
			t.Fatalf("%s: status=%d type=%q body=%q", path, resp.Code, resp.Header().Get("Content-Type"), resp.Body)
		}
	}
	share := localHLSTestShare(t, "stream", 42, localHLSTestNow.Add(time.Hour).Unix())
	h.server.now = func() time.Time { return localHLSTestNow }
	const capabilities = "/v1/config/frontend/supported_streams"
	checkCapabilities := func(want string) {
		t.Helper()
		resp := do(capabilities, "", "")
		if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("capabilities: %d %q", resp.Code, resp.Body)
		}
		var envelope struct {
			Code string `json:"code"`
			Data any    `json:"data"`
		}
		if err := json.Unmarshal(resp.Body.Bytes(), &envelope); err != nil || envelope.Code != "000" {
			t.Fatalf("invalid capabilities envelope: %v %q", err, resp.Body)
		}
		assertSessionItemJSON(t, envelope.Data, want)
	}
	checkCapabilities(`{"streams":[]}`)
	send(init, frag) // The pipe is still not ready without a validated HLS snapshot.
	checkCapabilities(`{"streams":[]}`)
	send(snap)
	cliPipeWait(t, m)
	checkCapabilities(`{"streams":[{"format":"fmp4","enabled":true,"readonly":true,"name":"Fragmented MP4","description":"Low latency streaming via HTTP","latency":"2-5s","endpoint":"/v1/cams/{id}/stream","mime_type":"video/mp4","features":["low_latency","seek","pause"]}]}`)
	for _, path := range []string{stream, playlist, segment} {
		check(path, "", "bytes=0-4", 401, "application/json", nil)
		check(path+"?token="+localHLSTestSession, "", "bytes=0-4", 401, "application/json", nil)
		check(path, share, "bytes=0-4", 401, "application/json", nil)
		check(strings.Replace(path, "/42/", "/43/", 1), localHLSTestSession, "bytes=0-4", 404, "application/json", nil)
		repo.stubSessions.authErr = store.ErrTokenInvalid
		check(path, localHLSTestSession, "bytes=0-4", 401, "application/json", nil)
		repo.stubSessions.authErr = store.ErrUserAgentMismatch
		check(path, localHLSTestSession, "bytes=0-4", 401, "application/json", nil)
		repo.stubSessions.authErr = nil
		repo.stubSessions.p.UserID = 6
		check(path, localHLSTestSession, "bytes=0-4", 404, "application/json", nil)
		repo.stubSessions.p.UserID = 5
		repo.cameraErr = store.ErrCameraNotFound
		check(path, localHLSTestSession, "bytes=0-4", 404, "application/json", nil)
		repo.cameraErr = nil
	}
	if repo.shareCalls != 0 {
		t.Fatal("CLI media consulted share access")
	}
	check(playlist+"?token=never-echo", localHLSTestSession, "", 200, "application/vnd.apple.mpegurl", []byte(snap.Snapshot.Playlist))
	check(segment, localHLSTestSession, "bytes=1-4", 206, "video/mp2t", asset.TS[1:5])
	check(strings.Replace(segment, "seg_0", "%73eg_0", 1), localHLSTestSession, "", 404, "", nil)
	check(strings.Replace(segment, "seg_0", "seg_1", 1), localHLSTestSession, "", 404, "application/json", nil)

	start := time.Now()
	resp := do(stream, localHLSTestSession, "")
	if resp.Code != 200 || resp.Header().Get("Content-Type") != "video/mp4" || !bytes.Equal(resp.Body.Bytes(), append(bytes.Clone(init.MP4), frag.MP4...)) || len(resp.writeDeadlines) == 0 {
		t.Fatalf("unexpected fMP4 response: status=%d flushes=%d body=%q", resp.Code, resp.flushes, resp.Body)
	}
	for _, d := range resp.writeDeadlines {
		if d.IsZero() || d.After(start.Add(time.Second)) {
			t.Fatalf("stream extended its absolute write deadline: %v", d)
		}
	}

	h.streamLifetime = cliStreamLifetime
	resp = &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: func() { _ = w.Close(); <-m.Done() }}
	h.ServeHTTP(resp, localHLSTestRequest(http.MethodGet, stream, localHLSTestSession))
	if resp.Code != 200 || !bytes.Equal(resp.Body.Bytes(), init.MP4) {
		t.Fatalf("committed stream replayed queued fragment or appended an error after EOF: %d %q", resp.Code, resp.Body)
	}
	checkCapabilities(`{"streams":[]}`)
	if got := do(stream, localHLSTestSession, ""); got.Code != 503 || strings.Contains(got.Body.String(), "ftyp") {
		t.Fatalf("stale fMP4 served after EOF: %d %q", got.Code, got.Body)
	}
	if got := do(playlist, localHLSTestSession, ""); got.Code == 200 || strings.Contains(got.Body.String(), "#EXTM3U") {
		t.Fatal("stale playlist served after EOF")
	}
	if got := do(segment, localHLSTestSession, "bytes=1-4"); got.Code == 206 {
		t.Fatal("stale segment served after EOF")
	}
}

func TestCLIMediaPipeAdopt(t *testing.T) {
	if mode := os.Getenv("ZH_TEST_CLI_PIPE"); mode != "" {
		m, err := StartCLIMediaPipe(t.Context(), 42)
		if mode != "valid" {
			if !errors.Is(err, errCLIMediaFD) {
				t.Fatalf("expected descriptor refusal, got %v", err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		if flags, err := unix.FcntlInt(cliMediaFD, unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
			t.Fatalf("adopted pipe not close-on-exec: %d %v", flags, err)
		}
		cliPipeWait(t, m)
		return
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	regular, err := os.CreateTemp(t.TempDir(), "not-a-pipe")
	if err != nil {
		t.Fatal(err)
	}
	defer regular.Close()
	fifoPath := filepath.Join(t.TempDir(), "named-pipe")
	if err := unix.Mkfifo(fifoPath, 0600); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(fifoPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	fifo := os.NewFile(uintptr(fd), "named-pipe")
	defer fifo.Close()
	for _, tc := range []struct {
		name string
		fds  []*os.File
	}{
		{"missing", nil}, {"wrong direction", []*os.File{w}}, {"regular", []*os.File{regular}},
		{"named", []*os.File{fifo}}, {"extra", []*os.File{r, regular}}, {"valid", []*os.File{r}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCLIMediaPipeAdopt$")
			cmd.Env = []string{"ZH_TEST_CLI_PIPE=" + tc.name}
			cmd.ExtraFiles = tc.fds
			if tc.name == "valid" {
				writer := stagingpipe.NewWriter(w)
				for _, rec := range []stagingpipe.Record{cliPipeInit(), cliPipeFragment(1), cliPipeSnapshot(0, 1)} {
					if err := writer.Write(rec); err != nil {
						t.Fatal(err)
					}
				}
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("descriptor test process: %v\n%s", err, out)
			}
		})
	}
}
