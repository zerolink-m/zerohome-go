package vp8encoder

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/ingest"
	"github.com/zerolink-m/zerohome-go/internal/media/ivf"
)

func TestWebMFrames(t *testing.T) {
	// Unknown-size Segment followed by one finite Cluster at 100 ms.
	video := []byte{0xa3, 0x85, 0x81, 0, 0, 0x80, 2}
	audio := append([]byte{0xa3, 0xd4, 0x82, 0, 20, 0x80, 0x78}, make([]byte, 79)...)
	for _, tc := range []struct {
		name   string
		blocks []byte
		want   string
		err    error
	}{
		{"both", append(append(video, audio...), 0xa3, 0x85, 0x81, 0, 50, 0, 3), "vav", io.ErrUnexpectedEOF},
		{"before video", append(audio, video...), "v", io.ErrUnexpectedEOF},
		{"duplicate", append(video, video...), "v", errWebM},
		{"short audio", []byte{0xa3, 0x85, 0x82, 0, 0, 0, 0}, "", errWebM},
		{"laced", []byte{0xa3, 0x85, 0x81, 0, 0, 2, 0}, "", errWebM},
		{"unknown track", []byte{0xa3, 0x85, 0x83, 0, 0, 0, 0}, "", errWebM},
		{"oversized", []byte{0xa3, 0x1f, 0xff, 0xff, 0xff}, "", errWebM},
		{"invalid vint", []byte{0}, "", errWebM},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			stream := []byte{0x18, 0x53, 0x80, 0x67, 0xff, 0x1f, 0x43, 0xb6, 0x75, byte(0x80 + 3 + len(tc.blocks)), 0xe7, 0x81, 100}
			_, err = dst.Write(append(stream, tc.blocks...))
			dst.Close()
			if err != nil {
				t.Fatal(err)
			}
			sub := ingest.New(0, 0).Subscribe(false)
			defer sub.Close()
			got := ""
			start := time.Now()
			err = webmFrames(t.Context(), src, sub, func(data []byte, d time.Duration) error {
				if len(data) != 1 || d != 50*time.Millisecond {
					t.Fatal("wrong video")
				}
				if data[0] == 3 && time.Since(start) < 50*time.Millisecond {
					t.Fatal("unpaced video")
				}
				got += "v"
				return nil
			}, func(data []byte) error {
				if len(data) != 80 || data[0] != 0x78 || time.Since(start) < 20*time.Millisecond {
					t.Fatal("wrong or unpaced audio")
				}
				got += "a"
				return nil
			})
			if got != tc.want || !errors.Is(err, tc.err) {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
}

func TestFrames(t *testing.T) {
	for _, tc := range []struct {
		name  string
		size  uint32
		stamp uint64
		want  error
	}{
		{"oversize", ivf.MaxFrameBytes + 1, 1, ivf.ErrInvalidSize},
		{"truncated", 2, 1, io.ErrUnexpectedEOF},
		{"duplicate", 1, 0, nil},
		{"early EOF", 1, 1, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, dst, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			stream := make([]byte, 32+2*13)
			copy(stream, "DKIF\x00\x00\x20\x00VP80\x10\x00\x10\x00")
			stream[16], stream[20] = 20, 1
			stream[32], stream[44] = 1, 2
			binary.LittleEndian.PutUint32(stream[45:], tc.size)
			binary.LittleEndian.PutUint64(stream[49:], tc.stamp)
			stream[57] = 3
			_, err = dst.Write(stream)
			dst.Close()
			if err != nil {
				t.Fatal(err)
			}
			sub := ingest.New(0, 0).Subscribe(false)
			defer sub.Close()
			n := 0
			err = frames(t.Context(), src, sub, func(data []byte, d time.Duration) error {
				if len(data) != 1 || int(data[0]) != 2+n || d != 50*time.Millisecond {
					t.Fatal("wrong frame or duration")
				}
				n++
				return nil
			})
			wantFrames := 1
			if tc.name == "early EOF" {
				wantFrames = 2
			}
			if n != wantFrames || err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("frames=%d error=%v", n, err)
			}
		})
	}
}
