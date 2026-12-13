// Package procgroup runs a direct child in a new Linux session and cleans up
// its original process group. It never signals by numeric PID or PGID.
//
// Ownership begins at launch: the kernel returns a pidfd from clone and the
// child becomes a session and group leader before exec. Group signals target
// that pidfd's kernel PID object, not whatever later has the same number. This
// works even if the leader has exited, while members of its original group
// remain. A process that changes group or session is outside this scope. Once
// Wait returns, the pidfd is closed and no further cleanup is attempted. The
// package does not discover or adopt old processes, reap descendants, or prove
// that all members are dead when Wait returns. Group signals are subject to
// the usual Linux permissions; use this with trusted commands. The caller
// must not arrange for another waiter or an auto-reaper to reap the child.
//
// Group signaling requires a kernel and syscall policy supporting
// PIDFD_SIGNAL_PROCESS_GROUP (Linux 6.9+). There is no numeric fallback.
package procgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// PIDFD_SIGNAL_PROCESS_GROUP from linux/pidfd.h (not yet in x/sys/unix).
const signalProcessGroup = 1 << 2

// Options configures the child's environment, I/O and shutdown. A nil Env
// inherits the environment, and nil streams use the null device, as in os/exec.
type Options struct {
	Dir            string
	Env            []string
	Stdin          io.Reader
	Stdout, Stderr io.Writer

	// TermGrace is the interval from group SIGTERM to group SIGKILL on
	// cancellation. Zero requests immediate escalation. The full interval
	// is allowed even if the leader exits, since other members may still be
	// shutting down.
	TermGrace time.Duration

	// WaitDelay is exec.Cmd.WaitDelay for I/O after the leader exits. Set it
	// when using exec I/O copiers and a process outside the group could retain
	// a pipe. It cannot interrupt a caller's blocked Read or Write method.
	WaitDelay time.Duration
}

// Process owns one command. It must not be copied.
type Process struct {
	done chan struct{}
	err  error // published by closing done
}

// Start launches a trusted executable without a shell. The context governs
// the run. On cancellation the group receives SIGTERM followed by SIGKILL;
// on unprompted leader exit, any remaining members receive SIGKILL immediately
// so inherited pipes do not hold up the run. A successful Start always starts
// a supervisor that calls the command's Wait exactly once. Use a cancellable
// context to stop a long-running command.
func Start(ctx context.Context, opts Options, name string, args ...string) (*Process, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.TermGrace < 0 || opts.WaitDelay < 0 {
		return nil, errors.New("procgroup: negative shutdown duration")
	}
	if err := checkSupport(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsupported, err)
	}

	cmd := exec.Command(name, args...)
	cmd.Dir, cmd.Env = opts.Dir, opts.Env
	cmd.Stdin, cmd.Stdout, cmd.Stderr = opts.Stdin, opts.Stdout, opts.Stderr
	cmd.WaitDelay = opts.WaitDelay
	fd := -1
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, PidFD: &fd}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &Process{done: make(chan struct{})}
	go p.supervise(ctx, cmd, fd, opts.TermGrace)
	return p, nil
}

// Done closes after the direct child has been waited on and exec's I/O handling
// is done. It does not indicate that descendants have been reaped. SIGKILL is
// not a wall-clock bound on Wait (for example, on a child stuck in kernel I/O).
func (p *Process) Done() <-chan struct{} { return p.done }

// Wait returns the command's wait error, along with any context cancellation or
// cleanup error. Wait may be called repeatedly and concurrently.
func (p *Process) Wait() error {
	<-p.done
	return p.err
}

func (p *Process) supervise(ctx context.Context, cmd *exec.Cmd, fd int, grace time.Duration) {
	defer close(p.done)
	// CLONE_PIDFD either returns the fd with the child or fails the clone.
	// Never use a numeric signal even if that invariant fails unexpectedly.
	if fd < 0 {
		p.err = errors.Join(errors.New("procgroup: missing child pidfd; not signaling"), cmd.Wait())
		return
	}
	defer unix.Close(fd)

	// Observe exit independently of exec's I/O copiers, which could be waiting
	// for a descendant to close an inherited descriptor. WNOWAIT leaves exit
	// status and reaping to cmd.Wait. The fd remains ours until after Wait.
	exit := make(chan error, 1)
	go func() { exit <- waitid(fd, unix.WEXITED|unix.WNOWAIT) }()
	var stopErr, observeErr error
	select {
	case observeErr = <-exit:
		stopErr = ctx.Err()
		exit = nil
	case <-ctx.Done():
		stopErr = ctx.Err()
	}

	var termErr error
	if stopErr != nil {
		termErr = signalOwned(fd, unix.SIGTERM)
		if grace > 0 {
			time.Sleep(grace)
		}
	}
	killErr := signalOwned(fd, unix.SIGKILL)
	if exit != nil {
		observeErr = <-exit
	}
	p.err = errors.Join(stopErr, observeErr, termErr, killErr, cmd.Wait())
}

func signalOwned(fd int, sig unix.Signal) error {
	err := unix.PidfdSendSignal(fd, sig, nil, signalProcessGroup)
	if err == nil || errors.Is(err, unix.ESRCH) {
		return nil // No group remains in the ESRCH case.
	}
	// If group signaling is denied, still try the direct child with the
	// same stable handle. Report the group failure even if that works.
	directErr := unix.PidfdSendSignal(fd, sig, nil, 0)
	if errors.Is(directErr, unix.ESRCH) {
		directErr = nil
	}
	return errors.Join(fmt.Errorf("procgroup: group %s: %w", sig, err), directErr)
}

func waitid(fd, options int) error {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PIDFD, fd, &info, options, nil)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func checkSupport() error {
	fd, err := unix.PidfdOpen(unix.Getpid(), 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	// Signal zero checks support without delivering a signal. If our PID
	// doesn't name a group, ESRCH is expected on a supporting kernel.
	if err := unix.PidfdSendSignal(fd, 0, nil, signalProcessGroup); err != nil && !errors.Is(err, unix.ESRCH) {
		return err
	}
	// We cannot wait on ourselves, but the kernel should understand P_PIDFD.
	if err := waitid(fd, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG); !errors.Is(err, unix.ECHILD) {
		return fmt.Errorf("waitid support probe: expected ECHILD, got %v", err)
	}
	return nil
}
