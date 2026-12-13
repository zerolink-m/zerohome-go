package hls_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/zerolink-m/zerohome-go/internal/media/hls"
)

func timeline(t *testing.T, window, retain int) *hls.Timeline {
	t.Helper()
	tl, err := hls.New(window, retain)
	if err != nil {
		t.Fatal(err)
	}
	return tl
}

func start(t *testing.T, tl *hls.Timeline, want uint64) *hls.Run {
	t.Helper()
	r, err := tl.Start()
	if err != nil {
		t.Fatal(err)
	}
	if r.StartSequence() != want {
		t.Fatalf("start = %d, want %d", r.StartSequence(), want)
	}
	return r
}

func name(r *hls.Run, seq uint64) string { return fmt.Sprintf(r.SegmentPattern(), seq) }

func snapshot(r *hls.Run, first uint64, count int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:%d\n", first)
	for i := range count {
		fmt.Fprintf(&b, "#EXTINF:2.000000,\n#EXT-X-PROGRAM-DATE-TIME:2026-01-01T00:00:00.000+0000\n%s\n", name(r, first+uint64(i)))
	}
	return b.String()
}

func publish(t *testing.T, r *hls.Run, text string, want ...string) {
	t.Helper()
	got, err := r.Publish(text)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("Publish = %v, %v; want %v, nil", got, err, want)
	}
}

func TestRestartAndDiscontinuity(t *testing.T) {
	tl := timeline(t, 3, 5)
	r0 := start(t, tl, 0)
	if tl.Playlist() != "" {
		t.Fatal("an empty run has a playlist")
	}
	if _, err := tl.Start(); !errors.Is(err, hls.ErrActive) {
		t.Fatalf("second start: %v", err)
	}
	publish(t, r0, snapshot(r0, 0, 3))
	body := snapshot(r0, 11, 3) // observed a later sliding window, not every segment
	publish(t, r0, body, name(r0, 0))
	if tl.Playlist() != body {
		t.Fatal("first run playlist was not preserved byte-for-byte")
	}
	if got := r0.Stop(); !slices.Equal(got, []string{name(r0, 1), name(r0, 2), name(r0, 11), name(r0, 12), name(r0, 13)}) {
		t.Fatalf("stop cleanup = %v", got)
	}
	r1 := start(t, tl, 14) // first advertised sequence + actual segment count
	if tl.Playlist() != "" || tl.HasSegment(name(r0, 13)) || r1.SegmentPattern() == r0.SegmentPattern() {
		t.Fatal("restart leaked playlist, segment or cache namespace")
	}
	if _, err := r0.Publish(snapshot(r0, 14, 1)); !errors.Is(err, hls.ErrInactive) {
		t.Fatalf("stale run publish: %v", err)
	}
	if got := r0.Stop(); len(got) != 0 {
		t.Fatalf("stale run stop: %v", got)
	}
	body = snapshot(r1, 14, 2)
	publish(t, r1, body)
	if want := strings.Replace(body, "#EXTINF:", "#EXT-X-DISCONTINUITY\n#EXTINF:", 1); tl.Playlist() != want {
		t.Fatalf("first restart playlist:\n%s", tl.Playlist())
	}
	body = snapshot(r1, 15, 3)
	publish(t, r1, body)
	if want := strings.Replace(body, "#EXT-X-MEDIA-SEQUENCE:15\n", "#EXT-X-MEDIA-SEQUENCE:15\n#EXT-X-DISCONTINUITY-SEQUENCE:1\n", 1); tl.Playlist() != want {
		t.Fatalf("sliding restart playlist:\n%s", tl.Playlist())
	}
	r1.Stop()
	r2 := start(t, tl, 18)
	r2.Stop() // failed startup advances the pinned sequence and epoch by one
	r3 := start(t, tl, 19)
	body = strings.ReplaceAll(snapshot(r3, 19, 1), "\n", "\r\n")
	publish(t, r3, body)
	want := strings.Replace(body, "#EXT-X-MEDIA-SEQUENCE:19\r\n", "#EXT-X-MEDIA-SEQUENCE:19\r\n#EXT-X-DISCONTINUITY-SEQUENCE:2\r\n#EXT-X-DISCONTINUITY\r\n", 1)
	if tl.Playlist() != want {
		t.Fatalf("third restart playlist:\n%s", tl.Playlist())
	}
}

func TestFirstObservationAfterRestartBoundarySlides(t *testing.T) {
	tl := timeline(t, 3, 3)
	start(t, tl, 0).Stop()
	r := start(t, tl, 1)
	body := snapshot(r, 4, 2)
	publish(t, r, body)
	want := strings.Replace(body, "#EXT-X-MEDIA-SEQUENCE:4\n", "#EXT-X-MEDIA-SEQUENCE:4\n#EXT-X-DISCONTINUITY-SEQUENCE:1\n", 1)
	if tl.Playlist() != want {
		t.Fatalf("late first observation:\n%s", tl.Playlist())
	}
}

func TestRetentionAndStaleSnapshots(t *testing.T) {
	for _, limits := range [][2]int{{0, 1}, {3, 2}, {1, -1}} {
		if _, err := hls.New(limits[0], limits[1]); err == nil {
			t.Fatalf("accepted invalid limits %v", limits)
		}
	}
	tl := timeline(t, 3, 4)
	r := start(t, tl, 0)
	publish(t, r, snapshot(r, 0, 3))
	for first := uint64(1); first < 50; first++ {
		body := snapshot(r, first, 3)
		if first == 1 {
			publish(t, r, body)
		} else {
			publish(t, r, body, name(r, first-2))
			if tl.HasSegment(name(r, first-2)) {
				t.Fatal("evicted segment remains available")
			}
		}
		publish(t, r, body) // repeated polls don't consume retention
		for seq := first - 1; seq <= first+2; seq++ {
			if !tl.HasSegment(name(r, seq)) {
				t.Fatalf("retained segment %d unavailable", seq)
			}
		}
	}
	body := tl.Playlist()
	for _, stale := range []string{snapshot(r, 48, 3), snapshot(r, 49, 2), snapshot(r, 50, 1)} {
		if _, err := r.Publish(stale); !errors.Is(err, hls.ErrStalePlaylist) {
			t.Fatalf("stale snapshot: %v", err)
		}
	}
	if tl.Playlist() != body {
		t.Fatal("stale update changed the playlist")
	}
	if got := r.Stop(); !slices.Equal(got, []string{name(r, 48), name(r, 49), name(r, 50), name(r, 51)}) {
		t.Fatalf("stop cleanup = %v", got)
	}
	start(t, tl, 52)
}

func TestInvalidSnapshotsDoNotPublish(t *testing.T) {
	tl := timeline(t, 2, 2)
	r := start(t, tl, 0)
	publish(t, r, snapshot(r, 0, 1))
	good := snapshot(r, 1, 1)
	last := name(r, 1)
	for _, bad := range []string{
		"../" + last, "/tmp/" + last, `..\` + last, "C:" + last,
		"%2e%2e%2f" + last, "%252e%252e%252f" + last, "//host/" + last,
		"https://host/" + last, last + "?token=x", last + "#frag", last + "\x00",
		" " + last, last + "/child.ts", name(r, 2), "seg_1_other.ts",
	} {
		if _, err := r.Publish(strings.Replace(good, last, bad, 1)); !errors.Is(err, hls.ErrInvalidPlaylist) {
			t.Errorf("invalid name %q: %v", bad, err)
		}
		if tl.HasSegment(bad) {
			t.Errorf("lookup accepted %q", bad)
		}
	}
	for _, bad := range []string{
		"", strings.TrimSuffix(good, "\n"), strings.Repeat("\n", 1<<20) + good,
		strings.Replace(good, "#EXT-X-MEDIA-SEQUENCE:1\n", "", 1),
		strings.Replace(good, "#EXT-X-MEDIA-SEQUENCE:1\n", "#EXT-X-MEDIA-SEQUENCE:1\n#EXT-X-MEDIA-SEQUENCE:1\n", 1),
		strings.Replace(good, "#EXT-X-MEDIA-SEQUENCE:1", "#EXT-X-MEDIA-SEQUENCE:+1", 1),
		strings.Replace(good, "#EXTINF:2.000000,", "#EXTINF:NaN,", 1),
		strings.TrimSuffix(good, last+"\n"), snapshot(r, 1, 3),
		strings.Replace(snapshot(r, 1, 2), name(r, 2), last, 1),
		good + "#EXT-X-DISCONTINUITY\n", good + "#EXT-X-DISCONTINUITY-SEQUENCE:20\n",
		good + "#EXT-X-KEY:METHOD=AES-128,URI=\"https://example.invalid/x\"\n",
		good + "#EXT-X-MAP:URI=\"../init.mp4\"\n",
	} {
		if _, err := r.Publish(bad); !errors.Is(err, hls.ErrInvalidPlaylist) {
			t.Errorf("invalid snapshot of %d bytes: %v", len(bad), err)
		}
	}
	old := name(r, 0)
	for _, bad := range []string{"./" + old, old + "?token=x", "%73" + old[1:], strings.ToUpper(old), "../" + old} {
		if tl.HasSegment(bad) {
			t.Errorf("lookup normalized %q", bad)
		}
	}
	if tl.Playlist() != snapshot(r, 0, 1) || !tl.HasSegment(old) || tl.HasSegment(last) {
		t.Fatal("rejected updates changed published state")
	}
	r.Stop()
	start(t, tl, 1)
}

func TestExactSequencesAndOverflow(t *testing.T) {
	tl := timeline(t, 2, 2)
	r := start(t, tl, 0)
	const beyondFloatPrecision = uint64(1<<53 + 1)
	publish(t, r, snapshot(r, beyondFloatPrecision, 2)+"#EXT-X-ENDLIST\n")
	r.Stop()
	r = start(t, tl, beyondFloatPrecision+2)
	if _, err := r.Publish(snapshot(r, math.MaxUint64-1, 2)); !errors.Is(err, hls.ErrSequenceExhausted) {
		t.Fatalf("overflowing sequence: %v", err)
	}
	if tl.Playlist() != "" {
		t.Fatal("overflow partially published")
	}
	publish(t, r, snapshot(r, math.MaxUint64-1, 1))
	r.Stop()
	if _, err := tl.Start(); !errors.Is(err, hls.ErrSequenceExhausted) {
		t.Fatalf("start after exhaustion: %v", err)
	}
}

func TestConcurrentPublicationAndReads(t *testing.T) {
	tl := timeline(t, 1, 1)
	r := start(t, tl, 0)
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			_, err := r.Publish(snapshot(r, uint64(i), 1))
			if err != nil && !errors.Is(err, hls.ErrStalePlaylist) {
				t.Errorf("concurrent publish: %v", err)
			}
			_ = tl.Playlist()
			_ = tl.HasSegment(name(r, uint64(i)))
		})
	}
	wg.Wait()
	if tl.Playlist() != snapshot(r, 49, 1) || !tl.HasSegment(name(r, 49)) {
		t.Fatal("latest sequence lost")
	}
}
