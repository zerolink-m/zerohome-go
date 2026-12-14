package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/stagingpipe"
	"github.com/zerolink-m/zerohome-go/internal/media/workerpipe"
	"github.com/zerolink-m/zerohome-go/internal/store"
	"golang.org/x/sys/unix"
)

const source = "ZHSRC1\x007\x00synthetic\x00554\x00/test\x00user\x00test-only"

func pipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(); w.Close() })
	if err := r.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := w.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return r, w
}

func TestDescriptorRejects(t *testing.T) {
	for i, bad := range []string{"", source + "\x00extra", source + strings.Repeat("x", 16384),
		strings.Replace(source, "ZHSRC1", "ZHSRC2", 1), strings.Replace(source, "7", "0", 1),
		strings.Replace(source, "554", "65536", 1), strings.Replace(source, "synthetic", "rtsp://synthetic", 1),
		strings.Replace(source, "/test", "https://synthetic", 1)} {
		r, w := pipe(t)
		go func() { io.WriteString(w, bad); w.Close() }()
		if _, _, err := descriptor(r); err != errConfig {
			t.Fatalf("accepted case %d", i)
		}
		r.Close()
	}
}

func TestPipeRestrictions(t *testing.T) {
	r, w := pipe(t)
	path := t.TempDir() + "/fifo"
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	fifo, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer fifo.Close()
	file, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	seen := map[uint64]bool{}
	for _, f := range []*os.File{w, fifo, file} {
		if _, err := adopt(int(f.Fd()), unix.O_RDONLY, seen); err == nil {
			t.Fatal("accepted non-pipe or wrong direction")
		}
	}
	fd, err := unix.Dup(int(r.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	in, err := adopt(fd, unix.O_RDONLY, seen)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if _, err := adopt(int(w.Fd()), unix.O_WRONLY, seen); err == nil {
		t.Fatal("accepted output loopback")
	}
}

func TestWorkerProcess(t *testing.T) {
	if os.Getenv("WORKER_TEST_CHILD") == "1" {
		os.Args = os.Args[:1]
		main()
		os.Exit(0)
	}
	if os.Getenv("ZEROHOME_TEST_FFMPEG") != "1" {
		t.Skip("set ZEROHOME_TEST_FFMPEG=1 for synthetic FFmpeg test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	generate := exec.CommandContext(ctx, "/usr/bin/ffmpeg", "-nostdin", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=128x96:rate=30", "-t", "8", "-threads", "1",
		"-c:v", "libx264", "-g", "30", "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_trailer", "-f", "mp4", "pipe:1")
	generate.Env = []string{"LC_ALL=C"}
	data, err := generate.Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"signal", "eof", "consumer-closed", "invalid-source"} {
		t.Run(mode, func(t *testing.T) {
			media, feed := pipe(t)
			private, config := pipe(t)
			output, bridge := pipe(t)
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWorkerProcess$")
			cmd.Env = []string{"WORKER_TEST_CHILD=1", "PATH=/nonexistent", "GOMAXPROCS=2"}
			cmd.ExtraFiles = []*os.File{media, private, bridge}
			var logs bytes.Buffer
			cmd.Stdout, cmd.Stderr = &logs, &logs
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					cmd.Process.Kill()
					cmd.Wait()
				}
			})
			media.Close()
			private.Close()
			bridge.Close()
			payload := source
			if mode == "invalid-source" {
				payload += "\x00extra"
			}
			if _, err := io.WriteString(config, payload); err != nil {
				t.Fatal(err)
			}
			config.Close()
			if mode != "invalid-source" {
				written := make(chan error, 1)
				go func() { _, err := feed.Write(data); written <- err }()
				var header workerpipe.Header
				want, _ := workerpipe.EncodeHeader(7, store.CameraStreamSource{Address: "synthetic", Port: 554, Path: "/test", Username: "user", Password: "test-only"})
				if _, err := io.ReadFull(output, header[:]); err != nil || header != want {
					t.Fatalf("source binding: %v", err)
				}
				if mode == "consumer-closed" {
					output.Close()
				} else {
					reader := stagingpipe.NewReader(output)
					var mp4 []byte
					var gotHLS bool
					for !gotHLS || len(mp4) < len(data) {
						rec, err := reader.Next()
						if err != nil {
							t.Fatal(err)
						}
						mp4 = append(mp4, rec.MP4...)
						gotHLS = gotHLS || rec.Kind == stagingpipe.HLS
					}
					if !bytes.Equal(mp4, data) {
						t.Fatal("changed fMP4")
					}
					if mode == "signal" {
						if err := cmd.Process.Signal(unix.SIGTERM); err != nil {
							t.Fatal(err)
						}
					} else {
						feed.Close()
					}
				}
				if err := <-written; err != nil && mode != "consumer-closed" {
					t.Fatal(err)
				}
			}
			err := cmd.Wait()
			if (err == nil) != (mode == "signal") || logs.Len() != 0 || ctx.Err() != nil || cmd.ProcessState.ExitCode() < 0 {
				t.Fatalf("worker exit %v, logged %d bytes", err, logs.Len())
			}
			if mode != "consumer-closed" {
				if rest, err := io.ReadAll(output); err != nil || len(rest) != 0 {
					t.Fatalf("unexpected tail %d, %v", len(rest), err)
				}
			}
		})
	}
}
