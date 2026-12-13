// Package recording accesses local recording metadata and file descriptors
// beneath an operator-provided root.
package recording

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrNotFound  = errors.New("recording not found")
	ErrDirectory = errors.New("recording directory unavailable")
)

type Metadata struct {
	ID        string `json:"id"`
	Filename  string `json:"filename"`
	Format    string `json:"format"`
	StartedAt int64  `json:"started_at"`
	SizeBytes int64  `json:"size_bytes"`
}

func ValidID(name string) bool {
	return utf8.ValidString(name) && !strings.ContainsAny(name, "/\\\x00") &&
		strings.EqualFold(filepath.Ext(strings.TrimLeft(name, ".")), ".mp4")
}

func metadata(name string, modified time.Time, size int64) Metadata {
	seconds := modified.Unix()
	if seconds < 0 && modified.Nanosecond() != 0 {
		seconds++ // Python int(st_mtime) truncates toward zero.
	}
	return Metadata{ID: name, Filename: name, Format: "mp4", StartedAt: seconds, SizeBytes: size}
}

// scopedPath checks the operator allowlist before any filesystem lookup. The
// Linux opener subsequently verifies every component without following links.
func scopedPath(root, path string) (string, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) == string(filepath.Separator) || path == "" {
		return "", ErrDirectory
	}
	for _, name := range []string{root, path} {
		for part := range strings.SplitSeq(filepath.ToSlash(name), "/") {
			if part == ".." || strings.ContainsRune(part, 0) {
				return "", ErrDirectory
			}
		}
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", ErrDirectory
	}
	rel, err := filepath.Rel(root, abs)
	if err != nil || !filepath.IsLocal(rel) {
		return "", ErrDirectory
	}
	return abs, nil
}

func Read(ctx context.Context, root, path, id string) (Metadata, error) {
	if !ValidID(id) {
		return Metadata{}, ErrNotFound
	}
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	path, err := scopedPath(root, path)
	if err != nil {
		return Metadata{}, err
	}
	dir, err := openDirectory(path)
	if err != nil {
		return Metadata{}, err
	}
	defer dir.close()
	return dir.stat(id)
}

func Walk(ctx context.Context, root, path string, yield func(Metadata) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := scopedPath(root, path)
	if err != nil {
		return err
	}
	dir, err := openDirectory(path)
	if err != nil {
		return err
	}
	defer dir.close()
	return dir.walk(ctx, yield)
}
