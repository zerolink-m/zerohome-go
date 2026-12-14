package stagingpipe

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func box(kind string, data ...[]byte) []byte {
	b := make([]byte, 8)
	copy(b[4:], kind)
	for _, d := range data {
		b = append(b, d...)
	}
	binary.BigEndian.PutUint32(b, uint32(len(b)))
	return b
}

func initRecord() Record {
	return Record{Kind: Init, MP4: slices.Concat(
		box("ftyp", []byte("iso5\x00\x00\x00\x00")),
		box("moov", box("mvhd", make([]byte, 100)),
			box("trak", box("tkhd", make([]byte, 4)), box("mdia", box("mdhd", []byte{0}), box("hdlr", []byte{0}), box("minf", []byte{0}))),
			box("mvex", box("trex", make([]byte, 24)))),
	)}
}

func fragmentRecord(seq uint32) Record {
	mfhd := make([]byte, 8)
	binary.BigEndian.PutUint32(mfhd[4:], seq)
	return Record{Kind: Fragment, MP4: slices.Concat(
		box("moof", box("mfhd", mfhd), box("traf", box("tfhd", []byte{0, 2, 0, 0, 0, 0, 0, 1}),
			box("tfdt", make([]byte, 8)), box("trun", []byte{0, 0, 0, 0, 0, 0, 0, 1}))),
		box("mdat", []byte{1, 2, 3}),
	)}
}

const stamp = "ABCDEFGHIJKLMNOPQRSTUVWXYZ-0"

func snapshotRecord(first uint64, count int) Record {
	var p strings.Builder
	fmt.Fprintf(&p, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:%d\n", first)
	s := &Snapshot{}
	for i := range count {
		seq := first + uint64(i)
		name := fmt.Sprintf("seg_%d_%s.ts", seq, stamp)
		fmt.Fprintf(&p, "#EXTINF:2.000000,\n#EXT-X-PROGRAM-DATE-TIME:2026-01-01T00:00:00.000+0000\n%s\n", name)
		data := make([]byte, 188*2)
		for j := 0; j < len(data); j += 188 {
			copy(data[j:], []byte{0x47, 0x40, 0x30, 0x10, byte(seq)})
		}
		s.Assets = append(s.Assets, Asset{Name: name, TS: data})
	}
	s.Playlist = p.String()
	return Record{Kind: HLS, Snapshot: s}
}

func frame(kind Kind, payload []byte) []byte {
	b := binary.BigEndian.AppendUint32([]byte{byte(kind)}, uint32(len(payload)))
	return append(b, payload...)
}

func wire(records ...Record) []byte {
	b := []byte(Preamble)
	for _, r := range records {
		payload := r.MP4
		if r.Kind == HLS {
			n, _ := snapshotSize(r.Snapshot)
			payload = encodeSnapshot(r.Snapshot, n)
		}
		b = append(b, frame(r.Kind, payload)...)
	}
	return b
}

type byteReader struct{ io.Reader }

func (r byteReader) Read(b []byte) (int, error) { return r.Reader.Read(b[:min(1, len(b))]) }

func TestRoundTrip(t *testing.T) {
	records := []Record{initRecord(), fragmentRecord(21), snapshotRecord(7, 1), snapshotRecord(7, 2),
		fragmentRecord(25), snapshotRecord(8, 3), snapshotRecord(20, 1)}
	slices.Reverse(records[5].Snapshot.Assets)
	var b bytes.Buffer
	w := NewWriter(&b)
	for _, rec := range records {
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(b.Bytes(), wire(records...)) {
		t.Fatal("unexpected wire bytes")
	}
	r := NewReader(byteReader{&b})
	for i, want := range records {
		got, err := r.Next()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("record %d: match=%t, err=%v", i, reflect.DeepEqual(got, want), err)
		}
		if got.Kind == HLS {
			// The reader keeps progress metadata only, not aliased asset data.
			clear(got.Snapshot.Assets[0].TS)
		}
	}
	for range 2 {
		if rec, err := r.Next(); rec.Kind != 0 || err != io.EOF {
			t.Fatalf("expected sticky EOF, got %v", err)
		}
	}
}

func TestFramingFailures(t *testing.T) {
	init := wire(initRecord())
	snap := snapshotRecord(1, 1).Snapshot
	size, _ := snapshotSize(snap)
	hls := encodeSnapshot(snap, size)
	nameLen := 4 + len(snap.Playlist) + 1
	tsLen := nameLen + 4 + len(snap.Assets[0].Name)
	replaceLength := func(payload []byte, at, n int) []byte {
		out := bytes.Clone(payload)
		binary.BigEndian.PutUint32(out[at:], uint32(n))
		return out
	}
	for _, tt := range []struct {
		name    string
		prefix  []byte
		bad     []byte
		prior   int
		wantErr error
	}{
		{"version", nil, []byte("ZHMEDIA\x02"), 0, ErrVersion},
		{"partial preamble", nil, []byte("ZHMED"), 0, io.ErrUnexpectedEOF},
		{"partial header", nil, append([]byte(Preamble), byte(Init), 0, 0), 0, io.ErrUnexpectedEOF},
		{"missing body", nil, append([]byte(Preamble), byte(Init), 0, 0, 0, 10), 0, io.ErrUnexpectedEOF},
		{"short body", nil, init[:len(init)-1], 0, io.ErrUnexpectedEOF},
		{"unknown kind", init, frame(0xff, []byte{1}), 1, ErrFrame},
		{"duplicate init", init, frame(Init, initRecord().MP4), 1, ErrFrame},
		{"fragment before init", []byte(Preamble), frame(Fragment, fragmentRecord(1).MP4), 0, ErrFrame},
		{"hls before init", []byte(Preamble), frame(HLS, hls), 0, ErrFrame},
		{"empty init", []byte(Preamble), frame(Init, nil), 0, ErrSize},
		{"oversized init", []byte(Preamble), binary.BigEndian.AppendUint32([]byte{byte(Init)}, MaxInitBytes+1), 0, ErrSize},
		{"oversized fragment", init, binary.BigEndian.AppendUint32([]byte{byte(Fragment)}, MaxFragmentBytes+1), 1, ErrSize},
		{"oversized HLS", init, binary.BigEndian.AppendUint32([]byte{byte(HLS)}, MaxSnapshotBytes+1), 1, ErrSize},
		{"oversized playlist", init, frame(HLS, replaceLength(hls, 0, MaxPlaylistBytes+1)), 1, ErrSize},
		{"oversized name", init, frame(HLS, replaceLength(hls, nameLen, MaxNameBytes+1)), 1, ErrSize},
		{"oversized TS", init, frame(HLS, replaceLength(hls, tsLen, MaxTSBytes+1)), 1, ErrSize},
		{"bad count", init, frame(HLS, append(bytes.Clone(hls[:nameLen-1]), 4)), 1, ErrSize},
		{"nested length exceeds frame", init, frame(HLS, replaceLength(hls, tsLen, len(snap.Assets[0].TS)+1)), 1, ErrSize},
		{"truncated HLS payload", init, frame(HLS, hls)[:5+len(hls)-1], 1, io.ErrUnexpectedEOF},
		{"HLS trailing bytes", init, frame(HLS, append(bytes.Clone(hls), 0)), 1, ErrSnapshot},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := bytes.NewReader(slices.Concat(tt.prefix, tt.bad))
			r := NewReader(source)
			for range tt.prior {
				if _, err := r.Next(); err != nil {
					t.Fatal(err)
				}
			}
			if out, err := r.Next(); out.Kind != 0 || !errors.Is(err, tt.wantErr) {
				t.Fatalf("expected %v, got %v", tt.wantErr, err)
			}
			n := source.Len()
			if out, err := r.Next(); out.Kind != 0 || !errors.Is(err, tt.wantErr) || source.Len() != n {
				t.Fatalf("reader consumed bytes or produced a record after failure: %v", err)
			}
		})
	}
}

func TestMP4Structure(t *testing.T) {
	init, frag := initRecord(), fragmentRecord(1)
	split := len(box("ftyp", make([]byte, 8)))
	pass := Record{Kind: Init, MP4: slices.Concat(binary.BigEndian.AppendUint64([]byte("\x00\x00\x00\x01ftyp"), 24), init.MP4[8:])}
	if _, err := NewReader(bytes.NewReader(wire(pass))).Next(); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name   string
		bad    Record
		prefix []Record
	}{
		{"swapped ftyp and moov", Record{Kind: Init, MP4: slices.Concat(init.MP4[split:], init.MP4[:split])}, nil},
		{"ends at EOF size", Record{Kind: Init, MP4: slices.Concat([]byte{0, 0, 0, 0}, init.MP4[4:])}, nil},
		{"invalid extended size", Record{Kind: Init, MP4: []byte("\x00\x00\x00\x01ftyp\xff\xff\xff\xff\xff\xff\xff\xff")}, nil},
		{"truncated moov", Record{Kind: Init, MP4: init.MP4[:len(init.MP4)-1]}, nil},
		{"empty moov", Record{Kind: Init, MP4: slices.Concat(init.MP4[:split], box("moov"))}, nil},
		{"trailing free box", Record{Kind: Init, MP4: slices.Concat(init.MP4, box("free"))}, nil},
		{"empty mdat", Record{Kind: Fragment, MP4: slices.Concat(frag.MP4[:len(frag.MP4)-11], box("mdat"))}, []Record{init}},
		{"mdat only", Record{Kind: Fragment, MP4: box("mdat", []byte{1})}, []Record{init}},
		{"moof only", Record{Kind: Fragment, MP4: frag.MP4[:len(frag.MP4)-11]}, []Record{init}},
		{"no traf", Record{Kind: Fragment, MP4: slices.Concat(box("moof", box("mfhd", make([]byte, 8))), box("mdat", []byte{1}))}, []Record{init}},
		{"extra fragment", Record{Kind: Fragment, MP4: slices.Concat(frag.MP4, frag.MP4)}, []Record{init}},
		{"duplicate fragment number", frag, []Record{init, frag}},
		{"backward fragment number", frag, []Record{init, fragmentRecord(2)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rejectRecord(t, ErrFrame, tt.bad, tt.prefix...)
		})
	}
}

func rejectRecord(t *testing.T, want error, bad Record, prefix ...Record) {
	t.Helper()
	var b bytes.Buffer
	w := NewWriter(&b)
	for _, rec := range prefix {
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	l := b.Len()
	if err := w.Write(bad); !errors.Is(err, want) || b.Len() != l {
		t.Fatalf("writer emitted invalid record or returned wrong error: %v", err)
	}
	if err := w.Write(initRecord()); !errors.Is(err, want) || b.Len() != l {
		t.Fatalf("writer failed to latch error: %v", err)
	}
	r := NewReader(bytes.NewReader(wire(append(prefix, bad)...)))
	for range prefix {
		if _, err := r.Next(); err != nil {
			t.Fatal(err)
		}
	}
	if out, err := r.Next(); out.Kind != 0 || !errors.Is(err, want) {
		t.Fatalf("reader accepted invalid record or returned wrong error: %v", err)
	}
}

func TestCollectSnapshot(t *testing.T) {
	dir := t.TempDir()
	want := snapshotRecord(5, 2).Snapshot
	open := func(name string) (*os.File, error) { return os.Open(filepath.Join(dir, name)) }
	for i, a := range want.Assets {
		if err := os.WriteFile(filepath.Join(dir, a.Name), a.TS, 0600); err != nil {
			t.Fatal(err)
		}
		got, next, err := CollectSnapshot(want.Playlist, 6, open)
		if i == 0 {
			if got != nil || next != 6 || err != nil {
				t.Fatalf("evicted window advanced: next=%d err=%v", next, err)
			}
		} else if err != nil || next != 7 || !reflect.DeepEqual(got, want) {
			t.Fatalf("incomplete snapshot: next=%d err=%v", next, err)
		}
	}
	if got, next, err := CollectSnapshot(want.Playlist, 7, nil); got != nil || next != 7 || err != nil {
		t.Fatal("unchanged window advanced")
	}
	if err := os.Truncate(filepath.Join(dir, want.Assets[1].Name), MaxTSBytes+1); err != nil {
		t.Fatal(err)
	}
	if got, next, err := CollectSnapshot(want.Playlist, 6, open); got != nil || next != 6 || !errors.Is(err, ErrSnapshot) {
		t.Fatal("accepted oversized segment")
	}
}

func TestHLSValidation(t *testing.T) {
	for name, mutate := range map[string]func(*Snapshot){
		"missing asset":   func(s *Snapshot) { s.Assets = s.Assets[:1] },
		"extra asset":     func(s *Snapshot) { s.Assets = append(s.Assets, snapshotRecord(9, 1).Snapshot.Assets[0]) },
		"duplicate asset": func(s *Snapshot) { s.Assets[1] = s.Assets[0] },
		"unlisted asset":  func(s *Snapshot) { s.Assets[0].Name = snapshotRecord(9, 1).Snapshot.Assets[0].Name },
		"timestamp tag suffix": func(s *Snapshot) {
			s.Playlist = strings.ReplaceAll(s.Playlist, "+0000", "+0000 https://example.invalid/a")
		},
		"EXTINF title":    func(s *Snapshot) { s.Playlist = strings.ReplaceAll(s.Playlist, "2.000000,", "2.000000,abc") },
		"ENDLIST":         func(s *Snapshot) { s.Playlist += "#EXT-X-ENDLIST\n" },
		"missing newline": func(s *Snapshot) { s.Playlist = strings.TrimSuffix(s.Playlist, "\n") },
		"reordered playlist entries": func(s *Snapshot) {
			s.Playlist = strings.NewReplacer(s.Assets[0].Name, s.Assets[1].Name, s.Assets[1].Name, s.Assets[0].Name).Replace(s.Playlist)
		},
		"different run stamp in window": func(s *Snapshot) { rename(s, strings.Replace(s.Assets[0].Name, "-0.ts", "-1.ts", 1)) },
		"wrong sequence":                func(s *Snapshot) { rename(s, strings.Replace(s.Assets[0].Name, "seg_1_", "seg_9_", 1)) },
		"leading zero alias":            func(s *Snapshot) { rename(s, strings.Replace(s.Assets[0].Name, "seg_1_", "seg_01_", 1)) },
		"subdirectory":                  func(s *Snapshot) { rename(s, "dir/"+s.Assets[0].Name) },
		"traversal":                     func(s *Snapshot) { rename(s, "../"+s.Assets[0].Name) },
		"backslash":                     func(s *Snapshot) { rename(s, `..\`+s.Assets[0].Name) },
		"URL":                           func(s *Snapshot) { rename(s, "http://example.invalid/"+s.Assets[0].Name) },
		"query":                         func(s *Snapshot) { rename(s, s.Assets[0].Name+"?key=value") },
		"fragment":                      func(s *Snapshot) { rename(s, s.Assets[0].Name+"#t=0") },
		"escaping":                      func(s *Snapshot) { rename(s, strings.Replace(s.Assets[0].Name, "seg_", "seg%5f", 1)) },
		"short packet":                  func(s *Snapshot) { s.Assets[0].TS = s.Assets[0].TS[:189] },
		"bad sync":                      func(s *Snapshot) { s.Assets[0].TS[188] = 0 },
		"bad adaptation size":           func(s *Snapshot) { s.Assets[0].TS[3], s.Assets[0].TS[4] = 0x30, 183 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := snapshotRecord(1, 2)
			mutate(bad.Snapshot)
			rejectRecord(t, ErrSnapshot, bad, initRecord())
		})
	}
	for _, tag := range []string{"#EXT-X-STREAM-INF:BANDWIDTH=2000", `#EXT-X-KEY:METHOD=AES-128,URI="key"`, `#EXT-X-MAP:URI="init.mp4"`, "# arbitrary comment", "#EXT-X-DISCONTINUITY"} {
		bad := snapshotRecord(1, 1)
		bad.Snapshot.Playlist = strings.Replace(bad.Snapshot.Playlist, "#EXTINF:", tag+"\n#EXTINF:", 1)
		rejectRecord(t, ErrSnapshot, bad, initRecord())
	}
}

func rename(s *Snapshot, name string) {
	s.Playlist = strings.Replace(s.Playlist, s.Assets[0].Name, name, 1)
	s.Assets[0].Name = name
}

func TestHLSProgress(t *testing.T) {
	prior := snapshotRecord(2, 2)
	for _, bad := range []Record{snapshotRecord(1, 3), snapshotRecord(3, 1), snapshotRecord(2, 1), prior, snapshotRecord(^uint64(0), 1)} {
		rejectRecord(t, ErrSnapshot, bad, initRecord(), prior)
	}
	bad := snapshotRecord(3, 2)
	bad.Snapshot.Assets[0].TS[22] = 1
	rejectRecord(t, ErrSnapshot, bad, initRecord(), prior)
	bad = snapshotRecord(4, 1)
	rename(bad.Snapshot, strings.Replace(bad.Snapshot.Assets[0].Name, "-0.ts", "-1.ts", 1))
	rejectRecord(t, ErrSnapshot, bad, initRecord(), prior)
}

type partialWriter struct{ bytes.Buffer }

func (w *partialWriter) Write(b []byte) (int, error) { return w.Buffer.Write(b[:len(b)-1]) }

func TestWriterShortWriteIsTerminal(t *testing.T) {
	var out partialWriter
	w := NewWriter(&out)
	if err := w.Write(initRecord()); err != io.ErrShortWrite {
		t.Fatal(err)
	}
	n := out.Len()
	if err := w.Write(initRecord()); err != io.ErrShortWrite || out.Len() != n {
		t.Fatalf("unexpected result after short write: %v", err)
	}
}

func FuzzNext(f *testing.F) {
	f.Add([]byte{})
	f.Add(wire(initRecord(), fragmentRecord(4), snapshotRecord(8, 2), snapshotRecord(8, 3)))
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for {
			if _, err := r.Next(); err != nil {
				if got, again := r.Next(); got.Kind != 0 || again != err {
					t.Fatalf("nonterminal decode error: %v then %v", err, again)
				}
				break
			}
		}
	})
}
