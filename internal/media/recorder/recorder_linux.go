package recorder

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/procgroup"
	"golang.org/x/sys/unix"
)

func recordGuarded(ctx context.Context, root string, cameraID int64, source []byte, ffmpeg string, timeout time.Duration, guard func(context.Context, func() error) error) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !validSource(source) {
		return "", ErrInput
	}
	dir, err := cameraDirectory(root, cameraID)
	if err != nil {
		return "", err
	}
	defer unix.Close(dir)
	pending := beginOutput(root, cameraID)
	defer pending.finish() // after process reaping and output close

	// FFmpeg receives a seekable stdout, not a path. O_TMPFILE keeps the inode
	// inaccessible by name until the completed file is linked into place.
	fd, err := unix.Openat(dir, ".", unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0600)
	if err != nil {
		return "", fmt.Errorf("%w: create temporary inode: %w", ErrDestination, err)
	}
	out := os.NewFile(uintptr(fd), "anonymous recording")
	defer out.Close()

	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	p, err := procgroup.Start(runCtx, procgroup.Options{
		Env: []string{"LC_ALL=C"}, Stdin: bytes.NewReader(source), Stdout: out,
		TermGrace: 200 * time.Millisecond, WaitDelay: 200 * time.Millisecond,
	}, ffmpeg, ffmpegArgs()...)
	if err == nil {
		err = p.Wait()
	}
	if runCtx.Err() != nil {
		return "", runCtx.Err()
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrProcess, err)
	}
	st, err := out.Stat()
	if err != nil || !st.Mode().IsRegular() || !completeOutput(out, st.Size()) {
		return "", ErrOutput
	}

	// The generated ID is a basename accepted by recording.ValidID. Linkat
	// is the commit point; it fails rather than overwriting any existing entry.
	name := fmt.Sprintf("%s-%s.mp4", time.Now().UTC().Format("20060102T150405Z"), rand.Text())
	pending.publishing(name) // before the guard can link it, through guard return
	procPath := fmt.Sprintf("/proc/self/fd/%d", fd)
	link := func() error {
		if err := runCtx.Err(); err != nil {
			return err
		}
		if err := unix.Linkat(unix.AT_FDCWD, procPath, dir, name, unix.AT_SYMLINK_FOLLOW); err != nil {
			return fmt.Errorf("%w: publish: %w", ErrDestination, err)
		}
		return nil
	}
	if guard != nil {
		err = guard(runCtx, link)
	} else {
		err = link()
	}
	if err != nil {
		return "", err
	}
	return name, nil
}

func checkDestination(root string, cameraID int64) error {
	dir, err := cameraDirectory(root, cameraID)
	if err == nil {
		unix.Close(dir)
	}
	return err
}

func cameraDirectory(root string, cameraID int64) (int, error) {
	if cameraID <= 0 || !filepath.IsAbs(root) || filepath.Clean(root) == "/" || strings.ContainsRune(root, 0) {
		return -1, ErrDestination
	}
	for part := range strings.SplitSeq(root, "/") {
		if part == ".." {
			return -1, ErrDestination
		}
	}
	const flags = unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC
	base, err := unix.Open("/", flags, 0)
	if err != nil {
		return -1, fmt.Errorf("%w: %w", ErrDestination, err)
	}
	defer unix.Close(base)
	rootFD, err := unix.Openat2(base, strings.TrimLeft(root, "/"), &unix.OpenHow{
		Flags: flags, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return -1, fmt.Errorf("%w: open scratch root: %w", ErrDestination, err)
	}
	defer unix.Close(rootFD)
	dir, err := unix.Openat2(rootFD, strconv.FormatInt(cameraID, 10), &unix.OpenHow{
		Flags: flags, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return -1, fmt.Errorf("%w: open camera directory: %w", ErrDestination, err)
	}
	return dir, nil
}

func ffmpegArgs() []string {
	return []string{
		"-hide_banner", "-nostdin", "-loglevel", "error", "-xerror", "-abort_on", "empty_output_stream",
		"-protocol_whitelist", "pipe", "-f", "mov", "-enable_drefs", "0", "-use_absolute_path", "0", "-i", "pipe:0",
		"-map", "0:v:0", "-map", "0:a:0?", "-map_metadata", "-1", "-map_chapters", "-1", "-c", "copy",
		"-fs", strconv.Itoa(maxOutputBytes), "-f", "mp4", "-fd", "1", "fd:",
	}
}
