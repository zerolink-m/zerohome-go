package workersupervisor

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/testmedia"
)

// ZEROHOME_TEST_FFMPEG=1 GOPROXY=off GOMAXPROCS=2 go test -race -count=1 -run '^TestOrdinaryWorker$' ./internal/media/workersupervisor
func TestOrdinaryWorker(t *testing.T) {
	testmedia.IsolatedWorker(t, "../../../cmd/zerohome-media-worker", exerciseWorker)
}

func exerciseWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	data, init, chunks := testmedia.SyntheticMP4(t, ctx, false)
	binding, _ := workerpipe.EncodeHeader(42, src)
	pipes := make(map[string]bool)
	var cmd *exec.Cmd
	var released int
	s := Supervisor{Launcher: func(context.Context) (*exec.Cmd, error) {
		cmd = exec.Command("/zerohome-media-worker")
		return cmd, nil
	}}
	s.Pin = func(context.Context) (Generation, error) {
		if released >= 2 {
			return Generation{}, ErrBinding
		}
		stop := make(chan struct{})
		var started, ready bool
		var count int
		return Generation{Binding: binding, Feed: func(ctx context.Context, w io.Writer) error {
			if _, err := w.Write(data); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
			case <-stop:
			}
			return nil
		}, Accept: func(_ context.Context, r stagingpipe.Record) error {
			switch r.Kind {
			case stagingpipe.Init:
				if started || !bytes.Equal(r.MP4, init) {
					return ErrConsumer
				}
				started = true
				// fd 4 was closed after reading the descriptor. The protocol
				// fixture separately checks all three inodes before adoption.
				for _, fd := range []int{3, 5} {
					link, err := os.Readlink(fmt.Sprintf("/proc/%d/fd/%d", cmd.Process.Pid, fd))
					if err != nil || !strings.HasPrefix(link, "pipe:[") || pipes[link] {
						return ErrConsumer
					}
					pipes[link] = true
				}
			case stagingpipe.Fragment:
				if !started || count >= len(chunks) || !bytes.Equal(r.MP4, chunks[count]) {
					return ErrConsumer
				}
				count++
			case stagingpipe.HLS:
				if len(r.Snapshot.Assets) == stagingpipe.MaxAssets {
					ready = true
				}
			}
			if ready && count == len(chunks) {
				if released == 0 {
					select {
					case <-stop:
					default:
						close(stop)
					}
				} else {
					cancel()
				}
			}
			return nil
		}, Release: func() error {
			if !testmedia.Clean(t, cmd) || !started || !ready || count != len(chunks) {
				t.Errorf("generation %d: init=%t fragments=%d HLS=%t", released, started, count, ready)
				return ErrCleanup
			}
			released++
			return nil
		}}, nil
	}
	if err := s.Run(ctx, 42, src); err != context.Canceled || released != 2 || len(pipes) != 4 {
		t.Fatalf("run: %v, released=%d live pipes=%d", err, released, len(pipes))
	}
}
