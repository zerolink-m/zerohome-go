package httpapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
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

func cliPipeWait(t *testing.T, m *CLIMediaPipe) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := m.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
}

func workerTestSource() store.CameraStreamSource {
	return store.CameraStreamSource{Address: "camera.invalid", Port: 554, Path: "/live", Username: "user", Password: "never-echo"}
}

// Independently encoded header vector for camera 42 and workerTestSource.
const workerHeaderHex = "5a484d4544494131000000000000002a5dfec6209611f1c0c2bc547c0389c97d8e09eacbeaba6e60bc97ca445990cabd"

type workerRepo struct {
	stubAccounts
	source store.CameraStreamSource
	denied bool
}

func (r *workerRepo) AuthenticateRequest(ctx context.Context, token, ua string, now time.Time) (store.Principal, error) {
	return (&localHLSTestRepo{}).AuthenticateRequest(ctx, token, ua, now)
}

func (r *workerRepo) ReadCameraStreamSource(_ context.Context, p store.Principal, id int64) (store.CameraStreamSource, error) {
	if r.denied || p.UserID != 5 || id != 42 {
		return store.CameraStreamSource{}, store.ErrCameraNotFound
	}
	return r.source, nil
}

func workerFixture(t *testing.T) (*CLIMediaPipe, *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	m := receiveMediaWorker(t.Context(), 42, r)
	t.Cleanup(func() { m.Close(); w.Close() })
	return m, w
}

type workerOutput struct {
	bytes.Buffer
	deadline time.Time
	short    bool
}

func (w *workerOutput) SetWriteDeadline(d time.Time) error { w.deadline = d; return nil }
func (w *workerOutput) Write(b []byte) (int, error) {
	if w.deadline.IsZero() {
		return 0, os.ErrNoDeadline
	}
	if w.short {
		b = b[:1]
	}
	return w.Buffer.Write(b)
}

func TestMediaWorkerWire(t *testing.T) {
	var got workerOutput
	var want bytes.Buffer
	prefix, err := hex.DecodeString(workerHeaderHex)
	if err != nil {
		t.Fatal(err)
	}
	want.Write(prefix)
	frames := stagingpipe.NewWriter(&want)
	writer, err := workerpipe.NewPipeWriter(t.Context(), &got, time.Second, 42, workerTestSource())
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []stagingpipe.Record{cliPipeInit(), cliPipeFragment(1), cliPipeSnapshot(0, 1), cliPipeFragment(2)} {
		if err := frames.Write(rec); err != nil {
			t.Fatal(err)
		}
		if err := writer.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(got.Bytes(), want.Bytes()) {
		t.Fatal("worker wire format changed")
	}
}

func TestMediaWorkerWriteFailures(t *testing.T) {
	var out workerOutput
	for _, id := range []int64{0, -1} {
		if _, err := workerpipe.NewPipeWriter(t.Context(), &out, time.Second, id, workerTestSource()); err == nil {
			t.Fatal("accepted invalid ID")
		}
	}
	for _, tc := range []struct {
		name  string
		first stagingpipe.Record
		want  error
		size  int
	}{
		{"canceled", cliPipeInit(), context.Canceled, 0},
		{"invalid first record", cliPipeFragment(1), stagingpipe.ErrFrame, 0},
		{"short header", cliPipeInit(), io.ErrShortWrite, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			out := &workerOutput{short: tc.want == io.ErrShortWrite}
			writer, err := workerpipe.NewPipeWriter(ctx, out, time.Second, 42, workerTestSource())
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == context.Canceled {
				cancel()
			}
			if writer.Write(tc.first) != tc.want || writer.Write(cliPipeInit()) != tc.want || out.Len() != tc.size {
				t.Fatal("writer failed to stop at first error")
			}
		})
	}
}

func TestMediaWorkerIdentity(t *testing.T) {
	header, _ := hex.DecodeString(workerHeaderHex)
	wrong := bytes.Clone(header)
	wrong[15]++
	for name, data := range map[string][]byte{"wrong camera": wrong, "truncated": header[:30], "raw staging": cliPipeInit().MP4} {
		t.Run(name, func(t *testing.T) {
			m, w := workerFixture(t)
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			w.Close()
			select {
			case <-m.Done():
				if m.Err() == nil || m.WaitReady(t.Context()) == nil {
					t.Fatal("accepted invalid header")
				}
			case <-time.After(time.Second):
				t.Fatal("did not reject header")
			}
		})
	}
}

func TestMediaWorkerDelivery(t *testing.T) {
	init, frag, snap := cliPipeInit(), cliPipeFragment(1), cliPipeSnapshot(0, 1)
	asset := snap.Snapshot.Assets[0]
	const stream = "/v1/cams/42/stream"
	const playlist = "/v1/cams/42/hls/playlist.m3u8"
	segment := "/v1/cams/42/hls/" + asset.Name
	for _, failure := range []string{"EOF", "malformed", stream, playlist, segment} {
		t.Run(failure, func(t *testing.T) {
			m, w := workerFixture(t)
			repo := &workerRepo{source: workerTestSource()}
			writer, err := workerpipe.NewPipeWriter(t.Context(), w, time.Second, 42, repo.source)
			if err != nil {
				t.Fatal(err)
			}
			for _, rec := range []stagingpipe.Record{init, frag, snap} {
				if err := writer.Write(rec); err != nil {
					t.Fatal(err)
				}
			}
			cliPipeWait(t, m)
			h, err := NewWithAccountsAndMediaWorker("", repo, AuthConfig{}, MediaConfig{}, m)
			if err != nil {
				t.Fatal(err)
			}
			request := func(path, token string, flush func()) *cameraStreamRecorder {
				t.Helper()
				r := localHLSTestRequest(http.MethodGet, path, token)
				if path == segment {
					r.Header.Set("Range", "bytes=1-4")
				}
				rr := &cameraStreamRecorder{ResponseRecorder: httptest.NewRecorder(), onFlush: flush}
				h.ServeHTTP(rr, r)
				if strings.Contains(rr.Body.String(), "never-echo") || rr.Header().Get("Cache-Control") != "private, no-store" {
					t.Fatal("unsafe response")
				}
				return rr
			}
			deny := func(path, token string) {
				t.Helper()
				resp := request(path, token, nil)
				if resp.Code < 400 {
					t.Fatalf("unexpected success: %s %d", path, resp.Code)
				}
			}
			for _, path := range []string{stream, playlist, segment} {
				deny(path+"?token="+localHLSTestSession, "")
				deny(strings.Replace(path, "/42/", "/43/", 1), localHLSTestSession)
				repo.denied = true
				deny(path, localHLSTestSession)
				repo.denied = false
			}
			if resp := request(playlist, localHLSTestSession, nil); resp.Code != 200 || resp.Body.String() != snap.Snapshot.Playlist {
				t.Fatal("playlist mismatch")
			}
			if resp := request(segment, localHLSTestSession, nil); resp.Code != 206 || !bytes.Equal(resp.Body.Bytes(), asset.TS[1:5]) {
				t.Fatal("range mismatch")
			}
			if failure == "EOF" || failure == "malformed" {
				flushes := 0
				resp := request(stream, localHLSTestSession, func() {
					flushes++
					if flushes == 2 {
						if failure == "EOF" {
							w.Close()
						} else {
							_, _ = w.Write([]byte{255, 0, 0, 0, 0})
						}
						select {
						case <-m.Done():
						case <-time.After(time.Second):
							t.Fatal("worker not stopped")
						}
					}
				})
				if resp.Code != 200 || !bytes.Equal(resp.Body.Bytes(), bytes.Join([][]byte{init.MP4, frag.MP4}, nil)) || m.Err() == nil {
					t.Fatal("invalid fMP4 delivery or termination")
				}
			} else {
				old := repo.source
				repo.source.Password += "changed"
				deny(failure, localHLSTestSession)
				select {
				case <-m.Done():
				case <-time.After(time.Second):
					t.Fatal("source change did not fence worker")
				}
				repo.source = old
			}
			for _, path := range []string{stream, playlist, segment} {
				deny(path, localHLSTestSession)
			}
		})
	}
}
