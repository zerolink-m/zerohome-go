package ivf

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"
	"testing/iotest"
)

func fileHeader() []byte {
	b := make([]byte, 32)
	copy(b, "DKIF")
	binary.LittleEndian.PutUint16(b[6:], 32)
	copy(b[8:], "VP80")
	binary.LittleEndian.PutUint16(b[12:], 128)
	binary.LittleEndian.PutUint16(b[14:], 96)
	binary.LittleEndian.PutUint32(b[16:], 24000)
	binary.LittleEndian.PutUint32(b[20:], 1001)
	binary.LittleEndian.PutUint32(b[24:], math.MaxUint32)
	return b
}

func frameHeader(size uint32, pts uint64) []byte {
	b := make([]byte, 12)
	binary.LittleEndian.PutUint32(b, size)
	binary.LittleEndian.PutUint64(b[4:], pts)
	return b
}

func TestReadFrames(t *testing.T) {
	const firstPTS = 1<<32 + 25
	b := fileHeader()
	b = append(b, frameHeader(3, firstPTS)...)
	b = append(b, 1, 2, 3)
	b = append(b, frameHeader(2, firstPTS+1)...)
	b = append(b, 4, 5)
	r, err := NewReader(iotest.OneByteReader(bytes.NewReader(b)))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := r.Header(), (Header{Width: 128, Height: 96, TimebaseNumerator: 1001, TimebaseDenominator: 24000, FrameCount: math.MaxUint32}); got != want {
		t.Fatalf("header = %+v, want %+v", got, want)
	}
	first, err := r.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if first.Timestamp != firstPTS || !bytes.Equal(first.Data, []byte{1, 2, 3}) {
		t.Fatalf("first frame = %+v", first)
	}
	if second.Timestamp != firstPTS+1 || !bytes.Equal(second.Data, []byte{4, 5}) {
		t.Fatalf("second frame = %+v", second)
	}
	for range 2 {
		if _, err := r.ReadFrame(); err != io.EOF {
			t.Fatalf("end of stream = %v, want EOF", err)
		}
	}
}

func TestInvalidFileHeaders(t *testing.T) {
	for _, n := range []int{0, 1, 31} {
		if _, err := NewReader(bytes.NewReader(fileHeader()[:n])); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("header length %d: got %v, want unexpected EOF", n, err)
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func([]byte)
	}{
		{"magic", func(b []byte) { b[0] = 'X' }},
		{"version", func(b []byte) { b[4] = 1 }},
		{"short length", func(b []byte) { b[6] = 31 }},
		{"extended length", func(b []byte) { b[6] = 33 }},
		{"codec", func(b []byte) { copy(b[8:], "VP90") }},
		{"width", func(b []byte) { clear(b[12:14]) }},
		{"height", func(b []byte) { clear(b[14:16]) }},
		{"zero denominator", func(b []byte) { clear(b[16:20]) }},
		{"zero numerator", func(b []byte) { clear(b[20:24]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := fileHeader()
			tc.mutate(b)
			if _, err := NewReader(bytes.NewReader(b)); !errors.Is(err, ErrInvalidHeader) {
				t.Fatalf("NewReader = %v, want invalid header", err)
			}
		})
	}
}

func TestInvalidFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
		want error
	}{
		{"header only", nil, io.EOF},
		{"partial frame header", frameHeader(5, 0)[:11], io.ErrUnexpectedEOF},
		{"missing payload", frameHeader(5, 0), io.ErrUnexpectedEOF},
		{"partial payload", append(frameHeader(5, 0), 1, 2), io.ErrUnexpectedEOF},
		{"zero size", frameHeader(0, 0), ErrInvalidSize},
		{"over limit", frameHeader(MaxFrameBytes+1, 0), ErrInvalidSize},
		{"huge size", frameHeader(math.MaxUint32, 0), ErrInvalidSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewReader(bytes.NewReader(append(fileHeader(), tc.data...)))
			if err != nil {
				t.Fatal(err)
			}
			f, err := r.ReadFrame()
			if !errors.Is(err, tc.want) || f.Data != nil {
				t.Fatalf("ReadFrame = %+v, %v; want no frame and %v", f, err, tc.want)
			}
			if _, nextErr := r.ReadFrame(); nextErr != err {
				t.Fatalf("subsequent ReadFrame = %v, want terminal error %v", nextErr, err)
			}
		})
	}
}

func TestMaxFrameSize(t *testing.T) {
	b := append(fileHeader(), frameHeader(MaxFrameBytes, 0)...)
	r, err := NewReader(io.MultiReader(bytes.NewReader(b), bytes.NewReader(make([]byte, MaxFrameBytes))))
	if err != nil {
		t.Fatal(err)
	}
	if f, err := r.ReadFrame(); err != nil || len(f.Data) != MaxFrameBytes {
		t.Fatalf("ReadFrame length = %d, error = %v", len(f.Data), err)
	}
}

func TestTicks90k(t *testing.T) {
	for _, tc := range []struct {
		name     string
		num, den uint32
		units    uint64
		want     uint64
		wantErr  error
	}{
		{"zero timestamp", 1, 5, 0, 0, nil},
		{"5 fps duration", 1, 5, 1, 18000, nil},
		{"fractional frame", 1001, 24000, 1, 3753, nil},
		{"fractional timestamps accumulate", 1001, 24000, 4, 15015, nil},
		{"large intermediate", 1, 90000, math.MaxUint64, math.MaxUint64, nil},
		{"overflow", math.MaxUint32, 1, math.MaxUint64, 0, ErrTimingOverflow},
		{"zero numerator", 0, 1, 1, 0, ErrInvalidHeader},
		{"zero denominator", 1, 0, 1, 0, ErrInvalidHeader},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := Header{TimebaseNumerator: tc.num, TimebaseDenominator: tc.den}
			if got, err := h.Ticks90k(tc.units); got != tc.want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("Ticks90k = %d, %v; want %d, %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
