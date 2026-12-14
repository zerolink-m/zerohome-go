// Package testmedia runs synthetic media tests in disposable Linux namespaces.
package testmedia

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
	"golang.org/x/sys/unix"
)

// IsolatedWorker runs exercise only in the isolated child. Launch processes
// synchronously from exercise so they inherit the locked thread's restrictions.
func IsolatedWorker(t *testing.T, workerPackage string, exercise func(*testing.T)) {
	t.Helper()
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("opt in to isolated synthetic FFmpeg")
	}
	if os.Getenv("ZH_NAMESPACE_INIT") == "1" {
		if os.Getpid() != 1 {
			t.Fatal("BLOCKED: expected private PID namespace")
		}
		isolate(t)
		exercise(t)
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dir := t.TempDir()
	build := exec.CommandContext(ctx, filepath.Join(runtime.GOROOT(), "bin/go"), "build", "-o", filepath.Join(dir, "zerohome-media-worker"), workerPackage)
	build.Env = append(os.Environ(), "GOPROXY=off", "GOMAXPROCS=2", "GOFLAGS=", "GOTOOLCHAIN=local")
	if err := build.Run(); err != nil {
		t.Fatalf("offline worker build: %v", err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The fixture supervisor is PID 1: even a test timeout destroys all children.
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.timeout=60s")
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

// SyntheticMP4 returns the input and its expected initialization and fragments.
func SyntheticMP4(t *testing.T, ctx context.Context, mirrored bool) ([]byte, []byte, [][]byte) {
	t.Helper()
	source := "testsrc2=size=128x96:rate=30"
	if mirrored {
		source += ",hflip"
	}
	gen := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", source, "-t", "8", "-threads", "1",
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
	return data, init, chunks
}

// Clean checks the isolated scratch space and process tree after each attempt.
func Clean(t *testing.T, cmd *exec.Cmd) bool {
	t.Helper()
	entries, err := os.ReadDir("/tmp")
	_, childErr := unix.Wait4(-1, nil, unix.WNOHANG, nil)
	if cmd.ProcessState == nil || !cmd.ProcessState.Success() || err != nil || len(entries) != 0 || !errors.Is(childErr, unix.ECHILD) {
		t.Errorf("status=%v scratch=%d remaining child check=%v", cmd.ProcessState, len(entries), childErr)
		return false
	}
	return true
}
