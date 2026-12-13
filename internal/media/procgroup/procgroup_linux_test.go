package procgroup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func requireSupport(t *testing.T) {
	t.Helper()
	if err := checkSupport(); err != nil {
		t.Skipf("pidfd group signaling unavailable: %v", err)
	}
}

func testBinary(t *testing.T) string {
	t.Helper()
	s, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func helperArgs(args ...string) []string {
	return append([]string{"-test.run=^TestHelperProcess$", "--"}, args...)
}

func TestStartErrorsAndExitStatus(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if p, err := Start(ctx, Options{}, testBinary(t)); p != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Start = %v, %v", p, err)
	}
	if p, err := Start(context.Background(), Options{TermGrace: -1}, testBinary(t)); p != nil || err == nil {
		t.Fatalf("invalid Start = %v, %v", p, err)
	}

	requireSupport(t)
	if p, err := Start(context.Background(), Options{}, filepath.Join(t.TempDir(), "missing")); p != nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing executable Start = %v, %v", p, err)
	}
	p, err := Start(context.Background(), Options{}, testBinary(t), helperArgs("exit7")...)
	if err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { wait <- p.Wait() }()
	select {
	case <-p.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("direct child did not finish")
	}
	for _, err := range []error{<-wait, p.Wait()} {
		var status *exec.ExitError
		if !errors.As(err, &status) || status.ExitCode() != 7 {
			t.Fatalf("Wait = %v, want exit 7", err)
		}
	}
}

func TestGroupCleanup(t *testing.T) {
	requireSupport(t)
	// The race runtime normally sleeps at exit, which would keep the
	// otherwise cooperative leader alive past the test's TERM grace.
	t.Setenv("GORACE", os.Getenv("GORACE")+" atexit_sleep_ms=0")
	for _, mode := range []string{"cancel", "stubborn", "natural"} {
		t.Run(mode, func(t *testing.T) {
			// Use a disposable subreaper so a descendant surviving its own
			// parent can be checked and reaped without relying on PID 1.
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, testBinary(t), helperArgs("harness", mode, t.TempDir())...)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("synthetic harness: %v\n%s", err, out)
			}
		})
	}
}

func runGroupCase(t *testing.T, mode, dir string) {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	// The sibling is also synthetic. It must survive cleanup of the target
	// group and exit normally only when its input is closed by this test.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	defer r.Close()
	binary := testBinary(t)
	other, err := Start(context.Background(), Options{Stdin: r}, binary, helperArgs("read")...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close(); _ = other.Wait() }()

	var out bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := time.Now()
	p, err := Start(ctx, Options{Stdout: &out, Stderr: os.Stderr, TermGrace: 500 * time.Millisecond}, binary, helperArgs("leader", mode, dir)...)
	if err != nil {
		t.Fatal(err)
	}
	pidText, err := waitFile(filepath.Join(dir, "ready"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(pidText))
	if err != nil || pid <= 1 {
		t.Fatalf("invalid synthetic descendant PID %q", pidText)
	}

	if mode != "natural" {
		started = time.Now()
		cancel()
	}
	select {
	case <-p.Done():
	case <-time.After(4 * time.Second):
		t.Fatal("cleanup did not finish with a descendant holding stdout open")
	}
	waitErr := p.Wait()

	// Verify the orphan was actually killed, not just that the leader was
	// reaped. Wait4 can only reap a child of this test harness.
	var status unix.WaitStatus
	var got int
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); {
		got, err = unix.Wait4(pid, &status, unix.WNOHANG, nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil || got != 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err != nil || got != pid || !status.Signaled() || status.Signal() != unix.SIGKILL {
		t.Fatalf("descendant wait = (%d, %v, %v), want SIGKILL", got, status, err)
	}
	if mode == "natural" {
		if waitErr != nil {
			t.Fatalf("natural Wait = %v", waitErr)
		}
	} else {
		if !errors.Is(waitErr, context.Canceled) || out.String() != "leader got TERM\n" {
			t.Fatalf("Wait = %v, stdout = %q; want canceled with leader receiving TERM", waitErr, &out)
		}
		var exit *exec.ExitError
		if mode == "stubborn" {
			if !errors.As(waitErr, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("Wait = %v; want leader killed after grace", waitErr)
			}
		} else if errors.As(waitErr, &exit) {
			t.Fatalf("Wait = %v; want leader to exit cleanly before escalation", waitErr)
		}
		if time.Since(started) < 500*time.Millisecond {
			t.Fatal("escalated before grace elapsed")
		}
		if _, err := os.Stat(filepath.Join(dir, "term")); err != nil {
			t.Fatalf("descendant did not get group TERM: %v", err)
		}
	}
	select {
	case <-other.Done():
		t.Fatalf("cleanup reached independent sibling: %v", other.Wait())
	default:
	}
	_ = w.Close()
	if err := other.Wait(); err != nil {
		t.Fatalf("independent sibling Wait = %v", err)
	}
}

func TestHelperProcess(t *testing.T) {
	if len(os.Args) < 4 || os.Args[2] != "--" {
		return
	}
	// Safety net for any synthetic descendant in case an assertion fails.
	time.AfterFunc(8*time.Second, func() { os.Exit(100) })
	args := os.Args[3:]
	switch args[0] {
	case "exit7":
		os.Exit(7)
	case "read":
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
	case "harness":
		runGroupCase(t, args[1], args[2])
	case "leader":
		term := make(chan os.Signal, 1)
		signal.Notify(term, syscall.SIGTERM)
		cmd := exec.Command(testBinary(t), helperArgs("descendant", args[2])...)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := waitFile(filepath.Join(args[2], "ready")); err != nil {
			t.Fatal(err)
		}
		if args[1] != "natural" {
			<-term
			fmt.Println("leader got TERM")
			if args[1] == "stubborn" {
				time.Sleep(8 * time.Second)
			}
		}
	case "descendant":
		term := make(chan os.Signal, 1)
		signal.Notify(term, syscall.SIGTERM)
		ready := filepath.Join(args[1], "ready")
		if err := os.WriteFile(ready+".tmp", []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(ready+".tmp", ready); err != nil {
			t.Fatal(err)
		}
		<-term
		if err := os.WriteFile(filepath.Join(args[1], "term"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(8 * time.Second) // Stay alive for escalation after the leader exits.
	default:
		t.Fatalf("unexpected helper mode %q", args[0])
	}
	os.Exit(0)
}

func waitFile(path string) ([]byte, error) {
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		contents, err := os.ReadFile(path)
		if !errors.Is(err, os.ErrNotExist) {
			return contents, err
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil, fmt.Errorf("timed out waiting for %s", path)
}
