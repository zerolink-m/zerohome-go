package stagingpipe

import (
	"context"
	"errors"
	"io"
	"os"
	"syscall"
	"testing"
	"time"
)

func pipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	return r, w
}

func TestReceiveStalls(t *testing.T) {
	for _, tc := range []struct {
		name string
		data []byte
		opts ReceiveOptions
		want error
		n    int
	}{
		{"partial preamble", []byte("ZH"), ReceiveOptions{ReadyTimeout: 40 * time.Millisecond}, ErrReadyTimeout, 0},
		{"startup missing HLS", wire(initRecord(), fragmentRecord(1)), ReceiveOptions{ReadyTimeout: 40 * time.Millisecond}, ErrReadyTimeout, 2},
		{"startup missing fragment", wire(initRecord(), snapshotRecord(0, 1)), ReceiveOptions{ReadyTimeout: 40 * time.Millisecond}, ErrReadyTimeout, 2},
		{"HLS stalls", wire(initRecord(), fragmentRecord(1), snapshotRecord(0, 1), fragmentRecord(2)), ReceiveOptions{HLSTimeout: 40 * time.Millisecond}, ErrHLSStall, 4},
		{"fragment stalls", wire(initRecord(), fragmentRecord(1), snapshotRecord(0, 1), snapshotRecord(0, 2)), ReceiveOptions{FragmentTimeout: 40 * time.Millisecond}, ErrFragmentStall, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, w := pipe(t)
			if err := w.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(tc.data); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var n int
			err := Receive(ctx, r, tc.opts, func(Record) error { n++; return nil })
			if !errors.Is(err, tc.want) || n != tc.n {
				t.Fatalf("got %d records and %v, want %d and %v", n, err, tc.n, tc.want)
			}
		})
	}
}

type signalReadPipe struct {
	*os.File
	reading chan struct{}
}

func (r signalReadPipe) Read(p []byte) (int, error) {
	close(r.reading)
	return r.File.Read(p)
}

func TestReceiveCancellation(t *testing.T) {
	r, _ := pipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wrapped := signalReadPipe{File: r, reading: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		result <- Receive(ctx, wrapped, ReceiveOptions{}, func(Record) error { return nil })
	}()
	select {
	case <-wrapped.reading:
	case <-time.After(2 * time.Second):
		t.Fatal("read did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not release stalled reader")
	}
}

func TestReceiveTerminalErrors(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		r, w := pipe(t)
		data := wire(initRecord(), fragmentRecord(1), snapshotRecord(0, 1))
		want := io.EOF
		if corrupt {
			data = append(data, frame(Fragment, []byte{1})...)
			want = ErrFrame
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		var n int
		err := Receive(context.Background(), r, ReceiveOptions{}, func(Record) error { n++; return nil })
		if !errors.Is(err, want) || n != 3 {
			t.Fatalf("got %d records and %v, want 3 and %v", n, err, want)
		}
	}
}

func TestPipeWriterStall(t *testing.T) {
	_, w := pipe(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	writer, err := NewPipeWriter(ctx, w, 75*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(initRecord()); err != nil {
		t.Fatal(err)
	}
	frag := fragmentRecord(1)
	frag.MP4 = append(frag.MP4[:len(frag.MP4)-11], box("mdat", make([]byte, 2<<20))...)
	if err := writer.Write(frag); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected write deadline, got %v", err)
	}
	if err := writer.Write(fragmentRecord(2)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected sticky write deadline, got %v", err)
	}
}

func TestPipeWriterPreservesBrokenPipe(t *testing.T) {
	r, w := pipe(t)
	writer, err := NewPipeWriter(context.Background(), w, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(initRecord()); !errors.Is(err, syscall.EPIPE) {
		t.Fatalf("expected consumer closed, got %v", err)
	}
}
