package main

import (
	"errors"
	"path/filepath"
	"strings"

	"github.com/zerolink-m/zerohome-go/internal/media/motionstore"
)

const motionRootEnv = "ZEROHOME_MOTION_ROOT"

// The operator must control the root, its ancestors and mounts. Pin it once at
// startup for both motion/<camera>/<name> and legacy <camera>/<name> reads.
func openMotionRoot(root string) (*motionstore.Local, error) {
	invalid := errors.New("invalid " + motionRootEnv + ": expected an existing absolute non-root directory without symlinks")
	if !filepath.IsAbs(root) || filepath.Dir(root) == root || filepath.Clean(root) != root || strings.ContainsAny(root, "\x00\r\n") {
		return nil, invalid
	}
	if resolved, err := filepath.EvalSymlinks(root); err != nil || resolved != root {
		return nil, invalid
	}
	local, err := motionstore.Open(root, 8<<20)
	if err != nil {
		return nil, errors.New("cannot open " + motionRootEnv + " (requires a readable directory on Linux)")
	}
	return local, nil
}
