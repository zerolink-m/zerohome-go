package recording

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

// File is an open regular recording and its descriptor-derived HTTP validators.
// The caller owns the descriptor and must close it.
type File struct {
	*os.File
	Size     int64
	Modified time.Time
	ETag     string
}

// OpenFile opens one recording beneath the trusted root without following links.
func OpenFile(ctx context.Context, root, path, id string) (File, error) {
	if !ValidID(id) {
		return File{}, ErrNotFound
	}
	if err := ctx.Err(); err != nil {
		return File{}, err
	}
	abs, err := scopedPath(root, path)
	if err != nil {
		return File{}, err
	}
	rel, err := filepath.Rel(root, abs)
	if err != nil {
		return File{}, ErrDirectory
	}
	return openFile(root, filepath.Join(rel, id))
}
