package store

import (
	"path/filepath"
	"strconv"
	"strings"
)

// ResolveRecordingRoot validates an operator opt-in without accessing the
// filesystem. Empty disables recording delivery. Readers still check every
// path component for symlinks when accessing recordings.
func ResolveRecordingRoot(root string) (string, error) {
	if root == "" {
		return "", nil
	}
	const invalid Error = "recording root must be an absolute non-root path without parent traversal or NUL bytes"
	if !filepath.IsAbs(root) || strings.ContainsRune(root, 0) {
		return "", invalid
	}
	// Reject traversal before cleaning; a discarded component could be a link.
	for component := range strings.SplitSeq(filepath.ToSlash(root), "/") {
		if component == ".." {
			return "", invalid
		}
	}
	root = filepath.Clean(root)
	if filepath.Dir(root) == root {
		return "", invalid
	}
	return root, nil
}

// MatchesCameraRecordingDirectory checks the persisted path against the exact
// directory assigned to the camera. Do not clean or otherwise reinterpret the
// persisted path: it is not an operator-controlled allowlist.
func MatchesCameraRecordingDirectory(root string, cameraID int64, path string) bool {
	root, err := ResolveRecordingRoot(root)
	return err == nil && root != "" && cameraID > 0 && path == filepath.Join(root, strconv.FormatInt(cameraID, 10))
}
