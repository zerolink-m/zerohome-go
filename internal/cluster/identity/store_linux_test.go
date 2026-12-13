package identity

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

func TestReadPinnedFormats(t *testing.T) {
	longID := strings.Repeat("уз", 32)
	for _, tc := range []struct {
		name, text, id string
		pending        bool
	}{
		{"legacy", " \t node-1 \n", "node-1", false},
		{"legacy newline and Python trim", "\x1cnode\r\nline\r\x1f", "node\nline", false},
		{"legacy JSON scalar", "  \"quoted\" \n", `"quoted"`, false},
		{"legacy truncated", longID + "more", longID, false},
		{"pending", "{\"node_id\": \" n\\u00e9 \" , \"state\": \"pending\"}\n", "né", true},
		{"registered", `{"node_id":"other","state":"registered"}`, "other", false},
		{"unknown state", `{"node_id":"other","state":"Pending","extra":true}`, "other", false},
		{"missing state", `{"node_id":"other"}`, "other", false},
		{"record truncated", `{"node_id":"` + longID + `more","state":"pending"}`, longID, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node-id")
			writeFixture(t, path, tc.text)
			want := Identity{NodeID: tc.id, Pending: tc.pending}
			if got, err := Read(path); err != nil || got != want {
				t.Fatalf("Read = %#v, %v; want %#v", got, err, want)
			}
			// An existing identity wins even over an invalid requested ID.
			if got, err := Provision(path, strings.Repeat("x", 65)); err != nil || got != want {
				t.Fatalf("Provision = %#v, %v; want %#v", got, err, want)
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != tc.text {
				t.Fatalf("existing record changed: %v", err)
			}
		})
	}
}

func TestInvalidRecordsAreNotReplacedOrEchoed(t *testing.T) {
	const secret = "fake-credential-marker"
	for _, text := range []string{
		"", " \n", "\xff" + secret, strings.Repeat("x", maxRecord+1),
		`{"secret":"` + secret + `"`, `{"secret":"` + secret + `"}`, `{"node_id":null}`,
		`{"node_id":false}`, `{"node_id":23}`, `{"node_id":{"secret":"` + secret + `"}}`, `{"node_id":"  "}`,
	} {
		path := filepath.Join(t.TempDir(), secret) // Errors must not include the path either.
		writeFixture(t, path, text)
		for _, load := range loaders {
			got, err := load(path)
			if got != (Identity{}) || !errors.Is(err, ErrRecord) || strings.Contains(err.Error(), secret) {
				t.Fatal("expected redacted invalid-record failure")
			}
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != text {
			t.Fatalf("rejected record changed: %v", err)
		}
	}
}

func TestPathAndFileSafety(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "node-id")
	if ValidPath("node-id") {
		t.Fatal("relative path unexpectedly accepted")
	}
	for _, bad := range []string{"", root + "/store/../node-id", path + "/", root + "//node-id", path + "\x00"} {
		for _, load := range loaders {
			if _, err := load(bad); !errors.Is(err, ErrPath) {
				t.Fatalf("expected ErrPath, got %v", err)
			}
		}
	}
	missingParent := filepath.Join(root, "missing")
	for _, load := range loaders {
		if _, err := load(filepath.Join(missingParent, "node-id")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("expected missing parent, got %v", err)
		}
	}
	if _, err := os.Lstat(missingParent); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("parent unexpectedly created: %v", err)
	}
	if _, err := Read(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected missing identity, got %v", err)
	}

	// All symlink targets, including the credential decoy, are in scratch.
	store := filepath.Join(root, "store")
	if err := os.Mkdir(store, 0700); err != nil {
		t.Fatal(err)
	}
	const text = "synthetic credential: must not be read as identity"
	target := filepath.Join(store, "node-id")
	writeFixture(t, target, text)
	for link, to := range map[string]string{
		path: target, filepath.Join(root, "parent-link"): store,
		filepath.Join(root, "dangling"): filepath.Join(root, "absent"),
	} {
		if err := os.Symlink(to, link); err != nil {
			t.Fatal(err)
		}
	}
	fifo := filepath.Join(root, "fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(root, "socket")
	// Use a short address via the scratch descriptor to stay within the
	// sockaddr_un pathname limit even when TempDir has a long path.
	socketFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(socketFD)
	scratch, err := os.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer scratch.Close()
	if err := unix.Bind(socketFD, &unix.SockaddrUnix{Name: fdPath(int(scratch.Fd())) + "/socket"}); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{path, fifo, socket, store, filepath.Join(root, "dangling")} {
		for _, load := range loaders {
			if got, err := load(file); got != (Identity{}) || !errors.Is(err, ErrRecord) {
				t.Fatalf("expected unsafe file rejection: %v", err)
			}
		}
	}
	for _, load := range loaders {
		if got, err := load(filepath.Join(root, "parent-link", "node-id")); got != (Identity{}) || !errors.Is(err, unix.ELOOP) {
			t.Fatalf("expected parent symlink rejection: %v", err)
		}
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != text {
		t.Fatalf("symlink target changed: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "absent")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("dangling target unexpectedly created: %v", err)
	}
}

func TestProvisionPending(t *testing.T) {
	t.Setenv("BOOTSTRAP_NODE_ID", "must-not-use-bootstrap-env")
	t.Setenv("BOOTSTRAP_JWT_SECRET_SESSION", "synthetic-session-secret")
	root := t.TempDir()
	path := filepath.Join(root, "node-id")
	for _, invalid := range []string{strings.Repeat("界", 65), "\xff"} {
		if _, err := Provision(path, invalid); !errors.Is(err, ErrRequestedID) {
			t.Fatalf("Provision invalid = %v", err)
		}
	}
	assertEntries(t, root, 0)
	value := strings.Repeat("界", 64)
	want := Identity{NodeID: value, Pending: true}
	if got, err := Provision(path, "\t"+value+"\n"); err != nil || got != want {
		t.Fatalf("Provision = %#v, %v; want %#v", got, err, want)
	}
	if got, err := Read(path); err != nil || got != want {
		t.Fatalf("Read = %#v, %v; want %#v", got, err, want)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		t.Fatalf("expected private regular file, got %v", info.Mode())
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]string
	if len(body) == 0 || body[len(body)-1] != '\n' || json.Unmarshal(body, &record) != nil ||
		len(record) != 2 || record["node_id"] != value || record["state"] != "pending" {
		t.Fatal("expected Python-compatible pending JSON record")
	}
	assertEntries(t, root, 1)

	path = filepath.Join(root, "generated")
	id, err := Provision(path, " \t ")
	if err != nil || !id.Pending || !regexp.MustCompile(`(?s)^.{1,52}-[0-9a-f]{10}$`).MatchString(id.NodeID) {
		t.Fatalf("invalid generated identity: %#v, %v", id, err)
	}
	if got, err := Provision(path, "another-id"); err != nil || got != id {
		t.Fatalf("generated identity did not persist: %#v, %v", got, err)
	}
}

func TestConcurrentProvisionAndRead(t *testing.T) {
	const count = 32
	root := t.TempDir()
	path := filepath.Join(root, "node-id")
	start, done := make(chan struct{}), make(chan struct{})
	results := make(chan Identity, count)
	var writers sync.WaitGroup
	for i := range count {
		writers.Go(func() {
			<-start
			id, err := Provision(path, fmt.Sprintf("candidate-%02d", i))
			if err != nil {
				t.Errorf("provisioner %d: %v", i, err)
			}
			results <- id
		})
	}
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			<-start
			for {
				select {
				case <-done:
					return
				default:
				}
				id, err := Read(path)
				if err != nil && !errors.Is(err, fs.ErrNotExist) || err == nil && !id.Pending {
					t.Errorf("reader saw an incomplete record: %#v, %v", id, err)
					return
				}
			}
		})
	}
	close(start)
	writers.Wait()
	close(done)
	readers.Wait()
	close(results)
	winner, err := Read(path)
	if err != nil || !winner.Pending || !strings.HasPrefix(winner.NodeID, "candidate-") {
		t.Fatalf("invalid winner: %#v, %v", winner, err)
	}
	for got := range results {
		if got != winner {
			t.Errorf("provisioner returned %#v, not winner %#v", got, winner)
		}
	}
	assertEntries(t, root, 1)
}

var loaders = []func(string) (Identity, error){Read, func(path string) (Identity, error) {
	return Provision(path, "replacement")
}}

func writeFixture(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
}

func assertEntries(t *testing.T, path string, count int) {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != count {
		t.Fatalf("expected %d directory entries, got %d: %v", count, len(entries), err)
	}
}

func TestMarkRegistered(t *testing.T) {
	path := filepath.Join(t.TempDir(), "id")
	id, err := Provision(path, "local")
	if err != nil {
		t.Fatal(err)
	}
	if err := MarkRegistered(path, Identity{NodeID: "other", Pending: true}); !errors.Is(err, ErrRecord) {
		t.Fatal(err)
	}
	if err := MarkRegistered(path, id); err != nil {
		t.Fatal(err)
	}
	if got, err := Read(path); err != nil || got.Pending || got.NodeID != id.NodeID {
		t.Fatalf("registered: %+v %v", got, err)
	}
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0600 {
		t.Fatalf("stat: %v %v", st, err)
	}
	if err := MarkRegistered(path, id); !errors.Is(err, ErrRecord) {
		t.Fatal("stale marker accepted")
	}
}
