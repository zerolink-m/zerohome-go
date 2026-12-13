package relay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zerolink-m/zerohome-go/internal/media/fmp4"
)

const (
	parityRevision = "2d9667fa5862e34a8cf7240a017bc40a61cc5a61"
	parityCamera   = 0x01020304
	parityOwner    = "owner-α"
	parityPuller   = "puller-β"
	paritySecret   = " \tparity-κey\n"
)

// Run with Python 3.10+ and a local checkout/object store containing the pin:
//
//	RELAY_PARITY_PYTHON_REPO=/path/to/zerocams GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off \
//	  go test -count=1 -v ./internal/media/relay -run '^TestRelayPythonParity$'
//
// No Python packages, upstream working-tree files, external sockets, app
// configuration, or database are used. Only ephemeral IPv4 loopback is bound.
func TestRelayPythonParity(t *testing.T) {
	repo := os.Getenv("RELAY_PARITY_PYTHON_REPO")
	if repo == "" {
		t.Skip("set RELAY_PARITY_PYTHON_REPO to a local Python reference repository")
	}
	peer, err := filepath.Abs("../../../scripts/parity/relay-peer.py")
	if err != nil {
		t.Fatal(err)
	}
	ref := t.TempDir()
	extractCtx, cancelExtract := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelExtract()
	for _, path := range []string{
		"app/core/context.py", "app/core/logging.py", "app/services/fmp4.py",
		"app/services/ingest/hub.py", "app/services/cluster/media_protocol.py",
		"app/services/cluster/media_transport.py", "app/services/cluster/media_client.py",
		"app/services/cluster/media_server.py",
	} {
		cmd := exec.CommandContext(extractCtx, "git", "--no-lazy-fetch", "-C", repo,
			"cat-file", "blob", parityRevision+":"+path)
		cmd.Env = append(os.Environ(), "GIT_ALLOW_PROTOCOL=", "GIT_NO_REPLACE_OBJECTS=1")
		blob, err := cmd.Output()
		if err != nil {
			var exit *exec.ExitError
			if errors.As(err, &exit) {
				t.Fatalf("extract %s at %s: %v\n%s", path, parityRevision, err, exit.Stderr)
			}
			t.Fatal(err)
		}
		parityWriteFile(t, filepath.Join(ref, filepath.Base(path)), blob)
	}
	movie, err := base64.StdEncoding.DecodeString(roundTripMovie)
	if err != nil {
		t.Fatal(err)
	}
	moviePath := filepath.Join(t.TempDir(), "movie.mp4")
	parityWriteFile(t, moviePath, movie)
	var splitter fmp4.Splitter
	fragments, err := splitter.Feed(movie)
	init, ok := splitter.Init()
	if err != nil || !ok || len(fragments) < 2 {
		t.Fatalf("split media fixture: init=%t fragments=%d err=%v", ok, len(fragments), err)
	}

	python := func(ctx context.Context, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "python3", append([]string{"-I", "-S", "-B", peer, ref, moviePath}, args...)...)
		cmd.Dir = filepath.Dir(moviePath)
		return cmd
	}
	checkWire := func(t *testing.T, ctx context.Context, owner, puller []byte) {
		t.Helper()
		dir := t.TempDir()
		ownerPath, pullerPath := filepath.Join(dir, "owner.wire"), filepath.Join(dir, "puller.wire")
		parityWriteFile(t, ownerPath, owner)
		parityWriteFile(t, pullerPath, puller)
		if out, err := python(ctx, "wire", ownerPath, pullerPath).CombinedOutput(); err != nil {
			t.Fatalf("Python wire comparison: %v\n%s", err, out)
		}
	}

	t.Run("GoPullsFromPython", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		proc := startParityPeer(t, python(ctx, "serve"))
		line, err := bufio.NewReader(proc.stdout).ReadString('\n')
		port, parseErr := strconv.ParseUint(strings.TrimSpace(line), 10, 16)
		if err != nil || parseErr != nil || port == 0 {
			t.Fatalf("read Python loopback port: %q, read=%v parse=%v", line, err, parseErr)
		}
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.FormatUint(port, 10)))
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		conn := &parityWire{Conn: raw}
		client, err := NewClientStream(conn, parityPuller, paritySecret, func(c net.Conn) error {
			if c != conn || !raw.RemoteAddr().(*net.TCPAddr).IP.Equal(net.IPv4(127, 0, 0, 1)) {
				return errors.New("not the scratch Python loopback peer")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		sub, err := client.Subscribe(parityCamera)
		if err != nil {
			t.Fatal(err)
		}
		want := func(kind uint8, payload []byte) {
			t.Helper()
			frame, err := sub.Next(ctx)
			checkFrame(t, frame, err, Frame{Type: kind, Channel: 1, Payload: payload})
		}
		want(TypeState, []byte(StateOnline))
		want(TypeInit, init)
		want(TypeFragment, fragments[0])
		proc.send(t, "live")
		want(TypeFragment, fragments[1])
		sub.Close()
		proc.wait(t) // Python saw its hub subscriber disappear before Go closes the socket.
		client.Close()
		checkWire(t, ctx, conn.in.Bytes(), conn.out.Bytes())
	})

	t.Run("PythonPullsFromGo", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		deadline, _ := ctx.Deadline()
		if err := listener.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		proc := startParityPeer(t, python(ctx, "pull", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)))
		raw, err := listener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		defer raw.Close()
		conn := &parityWire{Conn: raw}
		media := newPipeMedia()
		server := SubscriptionServer{
			NodeID: parityOwner, Secret: paritySecret, IdleTimeout: 120 * time.Second,
			Owns: func(_ context.Context, camera uint32) bool { return camera == parityCamera },
			OpenMedia: func(context.Context, uint32) (MediaSubscription, MediaSnapshot, error) {
				return media, MediaSnapshot{Init: init, GOP: fragments[:1], State: StateOnline}, nil
			},
		}
		done := make(chan error, 1)
		go func() { done <- server.Serve(ctx, conn) }()
		select {
		case media.items <- pipeMediaItem{MediaEvent: MediaEvent{Data: fragments[1]}}:
		case <-ctx.Done():
			t.Fatalf("Go source did not receive a subscription: %v", ctx.Err())
		}
		select {
		case <-media.closed:
		case <-ctx.Done():
			t.Fatalf("Go source did not receive unsubscribe: %v", ctx.Err())
		}
		proc.send(t, "finish")
		proc.wait(t)
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Go server: %v", err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		checkWire(t, ctx, conn.out.Bytes(), conn.in.Bytes())
	})
}

func parityWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

// One reader and one writer, each with its own buffer. Inspected after both
// I/O loops finish; exact comparisons are independent of TCP segmentation.
type parityWire struct {
	net.Conn
	in, out bytes.Buffer
}

func (c *parityWire) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.in.Write(p[:n])
	return n, err
}

func (c *parityWire) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.out.Write(p[:n])
	return n, err
}

type parityPeer struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	stderr bytes.Buffer
	waited bool
}

func startParityPeer(t *testing.T, cmd *exec.Cmd) *parityPeer {
	t.Helper()
	p := &parityPeer{cmd: cmd}
	var err error
	if p.stdin, err = cmd.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	if p.stdout, err = cmd.StdoutPipe(); err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = &p.stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !p.waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			if p.stderr.Len() != 0 {
				t.Logf("Python peer stderr:\n%s", &p.stderr)
			}
		}
	})
	return p
}

func (p *parityPeer) send(t *testing.T, text string) {
	t.Helper()
	if _, err := io.WriteString(p.stdin, text+"\n"); err != nil {
		t.Fatalf("signal Python peer: %v", err)
	}
}

func (p *parityPeer) wait(t *testing.T) {
	t.Helper()
	p.waited = true
	if err := p.cmd.Wait(); err != nil {
		t.Fatalf("Python peer: %v\n%s", err, &p.stderr)
	}
}
