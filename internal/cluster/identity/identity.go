// Package identity reads and provisions the local cluster node identity format
// used by ZeroHome 5.5.2 (Python revision 2d9667fa5862e34a8cf7240a017bc40a61cc5a61).
// It does not choose a default path, consult bootstrap environment variables,
// cache identity, or perform database registration.
//
// File operations require an explicit absolute, clean identity file path with an
// existing parent directory trusted by the caller. On Linux they reject symlinks
// in the entire path and nonregular identity files. New files are mode 0600;
// pending records are replaced only on explicit registration. Reads are capped at 4 KiB, and malformed
// JSON objects and non-string node IDs are rejected rather than used as legacy IDs.
// Storage requires procfs and openat2; provisioning also requires a filesystem
// supporting O_TMPFILE, hard links and directory fsync.
package identity

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxID     = 64 // Unicode code points, not bytes.
	maxRecord = 4096
)

var (
	// ErrPath indicates a missing or ambiguous path argument (not a missing file).
	ErrPath = errors.New("identity requires a clean absolute file path")
	// ErrRecord indicates an unsafe file type or invalid identity contents.
	ErrRecord = errors.New("invalid node identity record")
	// ErrRequestedID indicates an invalid explicitly requested ID on provision.
	ErrRequestedID = errors.New("requested node ID must be valid UTF-8 and at most 64 characters")
)

// Identity is the stable local node ID and its on-disk registration marker.
// Legacy text and JSON records without the exact "pending" marker are not pending.
type Identity struct {
	NodeID  string
	Pending bool
}

// Read reads the identity without modifying the filesystem. It never falls back
// to a requested ID, hostname, or generated value. A missing file or parent is
// reported as an error matching fs.ErrNotExist.
func Read(path string) (Identity, error) {
	if !ValidPath(path) {
		return Identity{}, ErrPath
	}
	return read(path)
}

// Provision returns the existing identity unchanged, or exclusively creates a
// durable pending identity. requestedID is trimmed and used only if the file is
// absent; a blank value generates a hostname-based ID with a random suffix.
// Concurrent provisioners adopt the winner. Errors after publication can leave
// the identity in place; a retry returns it, without allocating a replacement.
func Provision(path, requestedID string) (Identity, error) {
	if !ValidPath(path) {
		return Identity{}, ErrPath
	}
	return provision(path, requestedID)
}

// ValidPath checks the path syntax without opening the filesystem.
func ValidPath(path string) bool {
	return filepath.IsAbs(path) && path != string(filepath.Separator) &&
		filepath.Clean(path) == path && !strings.ContainsRune(path, 0)
}

func parse(body []byte) (Identity, error) {
	if len(body) > maxRecord || !utf8.Valid(body) {
		return Identity{}, ErrRecord
	}
	// Python's text reader normalizes newlines even for legacy IDs.
	value := trim(strings.ReplaceAll(strings.ReplaceAll(string(body), "\r\n", "\n"), "\r", "\n"))
	id := Identity{}
	if strings.HasPrefix(value, "{") {
		// Unlike Python, do not interpret malformed object-shaped records as
		// legacy IDs or coerce non-string node_id values into IDs.
		var record map[string]json.RawMessage
		var nodeID *string
		if json.Unmarshal([]byte(value), &record) != nil || json.Unmarshal(record["node_id"], &nodeID) != nil || nodeID == nil {
			return Identity{}, ErrRecord
		}
		var state string
		id.Pending = json.Unmarshal(record["state"], &state) == nil && state == "pending"
		value = trim(*nodeID)
	}
	if value == "" {
		return Identity{}, ErrRecord
	}
	id.NodeID = truncate(value, maxID)
	return id, nil
}

func trim(value string) string {
	// Python str.strip includes these four additional control characters.
	return strings.TrimFunc(value, func(r rune) bool { return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f) })
}

func truncate(value string, limit int) string {
	for offset := range value {
		if limit == 0 {
			return value[:offset]
		}
		limit--
	}
	return value
}

// SafeNodeDirName maps an ID to a single filesystem-safe component, using the
// pinned Python transformation. Distinct IDs can map to the same component.
func SafeNodeDirName(nodeID string) string {
	name := strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, nodeID)
	name = strings.Trim(strings.ReplaceAll(name, "..", "__"), ".")
	if name == "" {
		return "node"
	}
	return truncate(name, maxID)
}

// MarkRegistered replaces a pending record only after registration committed.
// As with provisioning, the caller must trust the directory and must exclusively
// control this identity during registration. Legacy records remain untouched.
func MarkRegistered(path string, expected Identity) error {
	if !ValidPath(path) {
		return ErrPath
	}
	return markRegistered(path, expected)
}
