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
