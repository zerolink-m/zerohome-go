package workersupervisor

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

var src = store.CameraStreamSource{Address: "synthetic", Port: 554, Path: "live%20feed", Username: "dummy", Password: "test-only"}

// Re-exec only this test binary in an empty fixture directory. No shell,
// FFmpeg, camera or network. Use fd 3, not argv or environment, for scenario.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "zerohome-media-worker" {
		fixtureWorker()
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func fixtureWorker() {
	if len(os.Args) != 1 || len(os.Environ()) != 0 || syscall.SetNonblock(5, true) != nil {
		return
	}
	in, private, out := os.NewFile(3, "in"), os.NewFile(4, "private"), os.NewFile(5, "out")
	var ids []byte
	for _, fd := range []int{3, 4, 5} {
		var st syscall.Stat_t
		if syscall.Fstat(fd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
			return
		}
		ids = binary.BigEndian.AppendUint64(ids, st.Ino)
	}
	b, err := io.ReadAll(private)
	if err != nil || string(b) != "ZHSRC1\x0042\x00synthetic\x00554\x00live%20feed\x00dummy\x00test-only" {
		return
	}
	var mode [1]byte
	if _, err := io.ReadFull(in, mode[:]); err != nil {
		return
	}
	switch mode[0] {
	case 'x':
		return
	case 'm':
		other := src
		other.Password += "!"
		h, _ := workerpipe.EncodeHeader(42, other)
		_, _ = out.Write(h[:])
	case 'k':
		signal.Ignore(syscall.SIGTERM)
		fallthrough
	case 'i':
		box := func(name string, data ...[]byte) []byte {
			body := slices.Concat(data...)
			header := binary.BigEndian.AppendUint32(nil, uint32(len(body)+8))
			return slices.Concat(header, []byte(name), body)
		}
		init := slices.Concat(box("ftyp", make([]byte, 8)), box("moov", box("mvhd", ids),
			box("trak", box("tkhd", make([]byte, 4)), box("mdia", box("mdhd", []byte{1}), box("hdlr", []byte{1}), box("minf", []byte{1}))),
			box("mvex", box("trex", make([]byte, 24)))))
		w, err := workerpipe.NewPipeWriter(context.Background(), out, time.Second, 42, src)
		if err != nil || w.Write(stagingpipe.Record{Kind: stagingpipe.Init, MP4: init}) != nil {
			return
		}
	}
	// Stop reading: the supervisor must unblock its feeder and reap us.
	time.Sleep(30 * time.Second)
}

func fixture(t *testing.T, mode byte) (Supervisor, *Generation, *[]*exec.Cmd) {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "zerohome-media-worker")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(exe, bin); err != nil {
		t.Fatal(err)
	}
	h, _ := workerpipe.EncodeHeader(42, src)
	var commands []*exec.Cmd
	g := &Generation{Binding: h, Feed: func(ctx context.Context, w io.Writer) error {
		if _, err := w.Write([]byte{mode}); err != nil {
			return err
		}
		_, err := w.Write(make([]byte, 2<<20))
		if err == nil {
			<-ctx.Done()
		}
		return err
	}, Accept: func(context.Context, stagingpipe.Record) error { t.Error("unexpected record"); return ErrConsumer }, Release: func() error {
		for _, cmd := range commands {
			if cmd.Process != nil && cmd.ProcessState == nil {
				t.Error("release before reap")
			}
			for _, f := range cmd.ExtraFiles {
				if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
					t.Error("child pipe not closed")
				}
			}
		}
		return nil
	}}
	return Supervisor{Pin: func(context.Context) (Generation, error) { return *g, nil }, Launcher: func(context.Context) (*exec.Cmd, error) {
		cmd := exec.Command(bin)
		cmd.Dir = dir
		cmd.Env = []string{"SECRET=must-not-be-passed"}
		commands = append(commands, cmd)
		return cmd, nil
	}}, g, &commands
}

func TestFreshPipesAndReap(t *testing.T) {
	s, g, commands := fixture(t, 'i')
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	seen := map[uint64]bool{}
	released := 0
	release := g.Release
	g.Release = func() error { released++; return release() }
	g.Accept = func(_ context.Context, r stagingpipe.Record) error {
		if r.Kind != stagingpipe.Init || released != len(seen)/3 {
			t.Error("unexpected generation")
		}
		for pos := 32; pos < 56; pos += 8 {
			id := binary.BigEndian.Uint64(r.MP4[pos:])
			if seen[id] {
				t.Error("reused pipe")
			}
			seen[id] = true
		}
		if released == 0 {
			return (*commands)[0].Process.Kill()
		}
		cancel()
		return nil
	}
	if err := s.Run(ctx, 42, src); err != context.Canceled || released != 2 || len(seen) != 6 || len(*commands) != 2 {
		t.Fatalf("got %v, releases %d, pipes %d", err, released, len(seen))
	}
}

func TestEscalateAndReap(t *testing.T) {
	s, g, commands := fixture(t, 'k')
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	g.Accept = func(context.Context, stagingpipe.Record) error { cancel(); return nil }
	if err := s.Run(ctx, 42, src); err != ErrCleanup || len(*commands) != 1 {
		t.Fatalf("got %v, launches %d", err, len(*commands))
	}
	if (*commands)[0].ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("worker was not killed")
	}
}

func TestTerminalFailures(t *testing.T) {
	for _, mode := range []byte{'m', 'i'} {
		s, g, commands := fixture(t, mode)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		want := ErrBinding
		if mode == 'i' {
			want = ErrConsumer
			g.Accept = func(context.Context, stagingpipe.Record) error { return errors.New(src.Password) }
		}
		err := s.Run(ctx, 42, src)
		cancel()
		if err != want || len(*commands) != 1 {
			t.Fatalf("mode %c: %v, launches %d", mode, err, len(*commands))
		}
	}
}

func TestBudgetAndRepin(t *testing.T) {
	s, g, commands := fixture(t, 'x')
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := s.Run(ctx, 42, src); err != ErrGeneration || len(*commands) != 4 {
		t.Fatalf("%v, launches %d", err, len(*commands))
	}
	release := g.Release
	g.Release = func() error { g.Binding[16] ^= 1; return release() }
	if err := s.Run(ctx, 42, src); err != ErrBinding || len(*commands) != 5 {
		t.Fatalf("%v, launches %d", err, len(*commands))
	}
}

func TestFailClosed(t *testing.T) {
	s, g, commands := fixture(t, 'i')
	for _, mutate := range []func(*store.CameraStreamSource){
		func(v *store.CameraStreamSource) { v.Path = "rtsp://synthetic" }, func(v *store.CameraStreamSource) { v.Address = "rtsp://synthetic" },
		func(v *store.CameraStreamSource) { v.Port = 65536 }, func(v *store.CameraStreamSource) { v.Password += "\x00" },
		func(v *store.CameraStreamSource) { v.Username = strings.Repeat("a", 16<<10) },
	} {
		v := src
		mutate(&v)
		if _, err := descriptor(42, v); err != ErrBinding {
			t.Fatal("invalid descriptor accepted")
		}
	}
	if s.Run(t.Context(), 0, src) != ErrBinding || s.Run(t.Context(), 41, src) != ErrBinding || len(*commands) != 0 {
		t.Fatal("invalid identity launched")
	}
	s.Launcher = func(context.Context) (*exec.Cmd, error) { return exec.Command("/invalid", "argument"), nil }
	if s.Run(t.Context(), 42, src) != ErrLauncher {
		t.Fatal("launcher accepted arguments")
	}
	g.Release = func() error { return errors.New(src.Password) }
	if s.Run(t.Context(), 42, src) != ErrCleanup {
		t.Fatal("cleanup failure ignored")
	}
}
