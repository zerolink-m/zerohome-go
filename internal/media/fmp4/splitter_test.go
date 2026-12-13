package fmp4

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

func mp4Box(kind string, payload []byte, extended bool) []byte {
	size := 8 + len(payload)
	if extended {
		size += 8
	}
	b := make([]byte, size)
	copy(b[4:8], kind)
	if extended {
		binary.BigEndian.PutUint32(b, 1)
		binary.BigEndian.PutUint64(b[8:16], uint64(size))
		copy(b[16:], payload)
	} else {
		binary.BigEndian.PutUint32(b, uint32(size))
		copy(b[8:], payload)
	}
	return b
}

func TestSplitterArbitraryChunkBoundary(t *testing.T) {
	init := bytes.Join([][]byte{mp4Box("ftyp", []byte("ftyp"), false), mp4Box("moov", []byte("moof inside moov"), true)}, nil)
	fragment := bytes.Join([][]byte{mp4Box("moof", []byte{1, 2, 3}, false), mp4Box("mdat", []byte("moof inside mdat"), true)}, nil)
	standalone := mp4Box("sidx", []byte{4, 5, 6}, false)
	input := bytes.Join([][]byte{init, fragment, standalone, fragment}, nil)
	for width := 1; width <= len(input); width++ {
		var s Splitter
		var got [][]byte
		for i := 0; i < len(input); i += width {
			out, err := s.Feed(input[i:min(i+width, len(input))])
			if err != nil {
				t.Fatalf("width %d: %v", width, err)
			}
			got = append(got, out...)
		}
		if !reflect.DeepEqual(got, [][]byte{fragment, standalone, fragment}) {
			t.Fatalf("width %d: incorrect segments %v", width, got)
		}
		segment, ok := s.Init()
		if !ok || !bytes.Equal(segment, init) {
			t.Fatalf("width %d: incorrect init", width)
		}
		segment[0] ^= 0xff
		if next, _ := s.Init(); !bytes.Equal(next, init) {
			t.Fatal("init buffer exposed")
		}
	}
}

func TestSplitterLimitsAndIncomplete(t *testing.T) {
	var s Splitter
	out, err := s.Feed(mp4Box("ftyp", make([]byte, MaxInitBytes-8), false))
	if len(out) != 0 || err != nil {
		t.Fatalf("exact init bound: %v", err)
	}
	out, err = s.Feed(mp4Box("moof", nil, false))
	if len(out) != 0 || err != nil {
		t.Fatalf("incomplete fragment: %v", err)
	}
	for _, n := range []int{MaxFragmentBytes - 16, MaxFragmentBytes - 15} {
		box := mp4Box("mdat", make([]byte, n), false)
		out, err := s.Feed(box)
		if n == MaxFragmentBytes-16 {
			if err != nil || len(out) != 1 || len(out[0]) != MaxFragmentBytes {
				t.Fatalf("exact fragment bound: %v", err)
			}
			if _, err = s.Feed(mp4Box("moof", nil, false)); err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(err, ErrFragmentTooLarge) || out != nil {
			t.Fatalf("oversized fragment: %v", err)
		}
	}
	if _, ok := s.Init(); ok {
		t.Fatal("failed stream still usable")
	}
	s = Splitter{}
	if _, err := s.Feed(make([]byte, MaxInitBytes+1)); !errors.Is(err, ErrFragmentTooLarge) {
		t.Fatalf("missing init: %v", err)
	}
}

func TestStartsWithNonSync(t *testing.T) {
	u32 := func(values ...uint32) []byte {
		var out []byte
		for _, v := range values {
			out = binary.BigEndian.AppendUint32(out, v)
		}
		return out
	}
	maker := func(boxes ...[]byte) []byte {
		return mp4Box("moof", mp4Box("traf", bytes.Join(boxes, nil), false), true)
	}
	for _, tc := range []struct {
		name     string
		fragment []byte
		want     bool
	}{
		{"trun first", maker(mp4Box("trun", u32(5, 1, 0, sampleIsNonSync), false)), true},
		{"trun sample", maker(mp4Box("trun", u32(0x700, 1, 0, 0, sampleIsNonSync), false)), true},
		{"tfhd default", maker(mp4Box("tfhd", u32(0x20, 1, sampleIsNonSync), false), mp4Box("trun", u32(0, 1), false)), true},
		{"explicit sync overrides default", maker(mp4Box("tfhd", u32(0x20, 1, sampleIsNonSync), false), mp4Box("trun", u32(4, 1, 0), false)), false},
		{"short flags", maker(mp4Box("trun", u32(4, 1), false)), false},
		{"mdat not moof", mp4Box("mdat", []byte("moof"), false), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if StartsWithNonSync(tc.fragment) != tc.want {
				t.Fatal("incorrect first sample")
			}
		})
	}
}

func FuzzSplitter(f *testing.F) {
	f.Add([]byte("\x00\x00\x00\x08moof\x00\x00\x00\x08mdat"))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > MaxInitBytes {
			t.Skip()
		}
		var s Splitter
		_, _ = s.Feed(b[:len(b)/2])
		_, _ = s.Feed(b[len(b)/2:])
		_ = StartsWithNonSync(b)
	})
}
