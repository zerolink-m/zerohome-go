// Package workerpipe binds one trusted producer's stagingpipe stream to the
// exact DB source selected by its supervisor. This does not authenticate the
// writer or establish isolation. Never log the credential-derived header.
package workerpipe

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"strconv"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const magic = "ZHMEDIA1"

// Header contains the ASCII magic, big-endian camera ID and source digest.
type Header [16 + sha256.Size]byte

func (h *Header) ValidIdentity(id int64) bool {
	return id > 0 && string(h[:8]) == magic && binary.BigEndian.Uint64(h[8:16]) == uint64(id)
}

// EncodeHeader uses exact source bytes without normalization or URL parsing.
func EncodeHeader(id int64, src store.CameraStreamSource) (Header, error) {
	var header Header
	if id <= 0 {
		return header, errors.New("media worker requires a positive camera ID")
	}
	copy(header[:], magic)
	binary.BigEndian.PutUint64(header[8:16], uint64(id))
	h := sha256.New()
	h.Write(header[:16])
	for _, v := range []string{src.Address, strconv.Itoa(src.Port), src.Path, src.Username, src.Password} {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(v))))
		io.WriteString(h, v)
	}
	copy(header[16:], h.Sum(nil))
	return header, nil
}

// Prefix the first validated write, so even the header is covered by the
// PipeWriter deadline, cancellation and terminal error handling.
type boundPipe struct {
	stagingpipe.WritePipe
	header  Header
	started bool
}

func (p *boundPipe) Write(b []byte) (int, error) {
	if !p.started {
		n, err := p.WritePipe.Write(p.header[:])
		if err != nil {
			return 0, err
		}
		if n != len(p.header) {
			return 0, io.ErrShortWrite
		}
		p.started = true
	}
	return p.WritePipe.Write(b)
}

// NewPipeWriter creates a single-goroutine producer for one pinned source.
// The caller owns the exclusive anonymous pipe end and must close it on
// termination or any error. Never reuse the pipe for another generation.
func NewPipeWriter(ctx context.Context, pipe stagingpipe.WritePipe, timeout time.Duration, id int64, src store.CameraStreamSource) (*stagingpipe.PipeWriter, error) {
	if pipe == nil {
		return nil, stagingpipe.ErrOptions
	}
	header, err := EncodeHeader(id, src)
	if err != nil {
		return nil, err
	}
	return stagingpipe.NewPipeWriter(ctx, &boundPipe{WritePipe: pipe, header: header}, timeout)
}
