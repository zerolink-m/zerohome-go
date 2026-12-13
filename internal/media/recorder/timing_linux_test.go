package recorder

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
)

func timingBox(kind string, pieces ...[]byte) []byte {
	data := bytes.Join(pieces, nil)
	b := binary.BigEndian.AppendUint32(nil, uint32(8+len(data)))
	return append(append(b, kind...), data...)
}

func words(values ...uint32) []byte {
	var b []byte
	for _, v := range values {
		b = binary.BigEndian.AppendUint32(b, v)
	}
	return b
}

func timedInit(scale uint32) []byte {
	track := func(id, rate uint32, handler string) []byte {
		return timingBox("trak", timingBox("tkhd", words(0, 0, 0, id)),
			timingBox("mdia", timingBox("mdhd", words(1<<24, 0, 0, 0, 0, rate)),
				timingBox("hdlr", words(0, 0), []byte(handler))))
	}
	return append(timingBox("ftyp", []byte("isom")), timingBox("moov", track(1, 48000, "soun"), track(7, scale, "vide"))...)
}

func timedFragment(stamp uint64, nonSync bool) []byte {
	var flags uint32
	if nonSync {
		flags = 1 << 16
	}
	// Audio deliberately remains at zero; only video time should matter.
	audio := timingBox("traf", timingBox("tfhd", words(0, 1)), timingBox("tfdt", words(0, 0)))
	video := timingBox("traf", timingBox("tfhd", words(0, 7)), timingBox("tfdt", words(1<<24, uint32(stamp>>32), uint32(stamp))), timingBox("trun", words(4, 1, flags)))
	return append(timingBox("moof", audio, video), timingBox("mdat", []byte{1})...)
}

func TestDurationRotation(t *testing.T) {
	init := timedInit(1000)
	const base = 1<<63 + 8000
	a := timedFragment(base, false)
	b := timedFragment(base+499, false)
	c := timedFragment(base+500, true)
	d := timedFragment(base+850, false)
	e := timedFragment(base+1350, false)
	missing := bytes.ReplaceAll(d, []byte("tfdt"), []byte("free"))
	limits := Rotation{TargetDuration: 500 * time.Millisecond, MaxBytes: 4096, MaxClips: 3}
	one := limits
	one.MaxBytes = len(init) + len(a)
	first := limits
	first.MaxClips = 1
	for _, tc := range []struct {
		name      string
		limits    Rotation
		init      []byte
		fragments [][]byte
		want      [][]byte
		wantErr   error
	}{
		{"sync and exact boundary", limits, init, [][]byte{c, a, b, c, d, e}, [][]byte{bytes.Join([][]byte{a, b, c}, nil), d, e}, nil},
		{"early byte cut", one, init, [][]byte{a, b}, [][]byte{a, b}, nil},
		{"oversized GOP", one, init, [][]byte{a, c}, nil, ErrInput},
		{"clip cap", first, init, [][]byte{a, d, e}, [][]byte{a}, nil},
		{"repeated", limits, init, [][]byte{a, a}, nil, ErrInput},
		{"backward non-sync", limits, init, [][]byte{d, c}, nil, ErrInput},
		{"missing timestamp", limits, init, [][]byte{a, missing}, nil, ErrInput},
		{"zero scale", limits, timedInit(0), [][]byte{a}, nil, ErrInput},
		{"missing track", limits, framingFixture()[:32], [][]byte{a}, nil, ErrInput},
		{"error after publication", limits, init, [][]byte{a, d, missing}, [][]byte{a}, ErrInput},
		{"cancel after publication", limits, init, [][]byte{a, d, e}, [][]byte{a}, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := ingest.New(0, 0)
			gen := h.Reset(nil)
			sub := h.Subscribe(true)
			defer sub.Close()
			for _, f := range tc.fragments {
				if err := h.FeedRemote(gen, tc.init, f); err != nil {
					t.Fatal(err)
				}
			}
			h.Reset(nil)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			published := 0
			ids, err := tc.limits.consume(ctx, sub, func(clip []byte) (string, error) {
				if published >= len(tc.want) || !bytes.Equal(clip, append(bytes.Clone(tc.init), tc.want[published]...)) {
					t.Fatalf("unexpected clip %d: %x", published, clip)
				}
				published++
				if tc.wantErr == context.Canceled {
					cancel()
				}
				return "clip", nil
			})
			if !errors.Is(err, tc.wantErr) || len(ids) != len(tc.want) {
				t.Fatalf("got %v, %v; want %d clips, %v", ids, err, len(tc.want), tc.wantErr)
			}
		})
	}
}

func TestVideoDecodeTime(t *testing.T) {
	clock := videoClock{track: 7, scale: 3}
	fragment := func(boxes ...[]byte) []byte {
		return timingBox("moof", timingBox("traf", timingBox("tfhd", words(0, 7)), bytes.Join(boxes, nil)))
	}
	v0 := timingBox("tfdt", words(0, 4))
	stamp, err := clock.decodeTime(fragment(v0))
	if err != nil || stamp != 4 {
		t.Fatalf("v0 timestamp: %d, %v", stamp, err)
	}
	clock.last = stamp
	if !clock.reached(1333333333*time.Nanosecond) || clock.reached(1333333334*time.Nanosecond) {
		t.Fatal("incorrect fractional tick comparison")
	}
	for _, bad := range [][]byte{
		fragment(v0, v0),
		fragment(timingBox("tfdt", words(1<<24, 4))),
		fragment(timingBox("tfdt", words(2<<24, 0, 4))),
		fragment(timingBox("tfdt", words(1, 4))),
	} {
		if _, err := clock.decodeTime(bad); !errors.Is(err, ErrInput) {
			t.Fatalf("bad decode time accepted: %x", bad)
		}
	}
}

func TestInvalidTargets(t *testing.T) {
	root, _ := scratch(t)
	h := ingest.New(0, 0)
	for _, r := range []Rotation{{}, {TargetFragments: 1, TargetDuration: time.Second}, {TargetDuration: -1}, {TargetFragments: -1, TargetDuration: time.Second}} {
		r.MaxClips, r.MaxBytes = 1, 1024
		if _, err := RecordGeneration(t.Context(), root, 42, h, 99, r); !errors.Is(err, ErrInput) {
			t.Fatalf("%+v: %v", r, err)
		}
	}
}
