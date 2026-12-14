package workersupervisor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"golang.org/x/sys/unix"
)

// ZEROHOME_TEST_FFMPEG=1 GOPROXY=off GOMAXPROCS=2 go test -race -count=1 -run '^TestOrdinaryWorker$' ./internal/media/workersupervisor
func TestOrdinaryWorker(t *testing.T) {
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("opt in to isolated synthetic FFmpeg")
	}
	if os.Getenv("ZH_NAMESPACE_INIT") == "1" {
		if os.Getpid() != 1 {
			t.Fatal("BLOCKED: expected private PID namespace")
		}
		isolate(t)
		exerciseWorker(t)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dir := t.TempDir()
	build := exec.CommandContext(ctx, filepath.Join(runtime.GOROOT(), "bin/go"), "build", "-o", filepath.Join(dir, "zerohome-media-worker"), "../../../cmd/zerohome-media-worker")
	build.Env = append(os.Environ(), "GOPROXY=off", "GOMAXPROCS=2", "GOFLAGS=", "GOTOOLCHAIN=local")
	if err := build.Run(); err != nil {
		t.Fatalf("offline worker build: %v", err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The fixture supervisor is PID 1: even a test timeout destroys all children.
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestOrdinaryWorker$", "-test.timeout=60s")
	cmd.Dir = dir
	cmd.Env = []string{"ZEROHOME_TEST_FFMPEG=1", "ZH_NAMESPACE_INIT=1", "GOMAXPROCS=2"}
	for _, ns := range []string{"pid", "mnt", "net", "user"} {
		parent, err := os.Readlink("/proc/self/ns/" + ns)
		if err != nil {
			t.Fatalf("BLOCKED: parent namespace: %v", err)
		}
		cmd.Env = append(cmd.Env, "ZH_PARENT_"+ns+"="+parent)
	}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:                 unix.CLONE_NEWUSER | unix.CLONE_NEWPID | unix.CLONE_NEWNS | unix.CLONE_NEWNET,
		UidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Geteuid(), Size: 1}},
		GidMappings:                []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getegid(), Size: 1}},
		GidMappingsEnableSetgroups: false, Pdeathsig: syscall.SIGKILL,
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("BLOCKED: private namespaces: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("isolated fixture: %v", err)
	}
}

// No host /tmp, configuration, sockets, devices (except null), or media files.
// This helper runs only in the dedicated clone above. No uncontained fallback.
func isolate(t *testing.T) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("BLOCKED: isolate ordinary worker: %v", err)
		}
	}
	// procfs still describes the parent PID namespace. Refuse to modify
	// mounts or start media unless we are in the new namespace set.
	for _, ns := range []string{"pid", "mnt", "net", "user"} {
		ours, err := os.Readlink("/proc/self/ns/" + ns)
		must(err)
		if ours == os.Getenv("ZH_PARENT_"+ns) || os.Getenv("ZH_PARENT_"+ns) == "" {
			t.Fatalf("BLOCKED: missing private %s namespace", ns)
		}
	}
	must(unix.CloseRange(3, ^uint(0), unix.CLOSE_RANGE_CLOEXEC))
	must(unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	must(os.Mkdir("root", 0700))
	must(unix.Mount("tmpfs", "root", "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "size=1m,mode=0700"))
	for _, dir := range []string{"tmp", "proc", "dev", "usr/bin", "usr/lib", "usr/lib64"} {
		must(os.MkdirAll("root/"+dir, 0755))
	}
	must(os.Symlink("usr/lib", "root/lib"))
	must(os.Symlink("usr/lib64", "root/lib64"))
	for _, path := range []string{"/usr/lib", "/usr/lib64", "/usr/bin/ffmpeg", "/dev/null", "/zerohome-media-worker"} {
		from, to := path, "root"+path
		if path == "/zerohome-media-worker" {
			from = "zerohome-media-worker"
		}
		info, err := os.Stat(from)
		must(err)
		if !info.IsDir() {
			must(os.WriteFile(to, nil, 0600))
		}
		must(unix.Mount(from, to, "", unix.MS_BIND, ""))
		flags := uintptr(unix.MS_BIND | unix.MS_REMOUNT | unix.MS_RDONLY | unix.MS_NOSUID)
		if path != "/dev/null" {
			flags |= unix.MS_NODEV
		}
		must(unix.Mount("", to, "", flags, ""))
	}
	const flags = unix.MS_NODEV | unix.MS_NOSUID | unix.MS_NOEXEC
	must(unix.Mount("tmpfs", "root/tmp", "tmpfs", flags, "size=64m,mode=0700"))
	must(unix.Mount("proc", "root/proc", "proc", flags|unix.MS_RDONLY, ""))
	must(unix.Chroot("root"))
	must(os.Chdir("/"))
	// All Go threads share this mount namespace and filesystem root. Limit
	// the thread launching the two binaries and all its descendants.
	runtime.LockOSThread()
	t.Cleanup(runtime.UnlockOSThread)
	must(unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0))
	var caps [2]unix.CapUserData
	must(unix.Capset(&unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}, &caps[0]))
}

func exerciseWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	gen := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=30", "-t", "8", "-threads", "1",
		"-c:v", "libx264", "-g", "30", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer",
		"-f", "mp4", "pipe:1")
	gen.Env = []string{}
	data, err := gen.Output()
	if err != nil {
		t.Fatalf("synthetic generator: %v", err)
	}
	var split fmp4.Splitter
	chunks, err := split.Feed(data)
	init, ok := split.Init()
	if err != nil || !ok || len(chunks) != 8 {
		t.Fatal("bad synthetic input")
	}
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
			entries, err := os.ReadDir("/tmp")
			_, childErr := unix.Wait4(-1, nil, unix.WNOHANG, nil)
			if !started || !ready || count != len(chunks) || cmd.ProcessState == nil || !cmd.ProcessState.Success() || err != nil || len(entries) != 0 || !errors.Is(childErr, unix.ECHILD) {
				t.Errorf("generation %d: init=%t fragments=%d HLS=%t status=%v scratch=%d remaining child check=%v", released, started, count, ready, cmd.ProcessState, len(entries), childErr)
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
