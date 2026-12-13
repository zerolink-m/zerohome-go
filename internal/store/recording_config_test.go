package store

import (
	"path/filepath"
	"testing"
)

func TestMatchesCameraRecordingDirectory(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "42")
	sep := string(filepath.Separator)
	for _, tc := range []struct {
		name, root, path string
		cameraID         int64
		match            bool
	}{
		{name: "assigned directory", root: root, cameraID: 42, path: path, match: true},
		{name: "normalized operator root", root: root + sep + "." + sep, cameraID: 42, path: path, match: true},
		{name: "disabled", cameraID: 42, path: path},
		{name: "invalid root", root: root + sep + "..", cameraID: 42, path: path},
		{name: "another camera", root: root, cameraID: 42, path: filepath.Join(root, "43")},
		{name: "base itself", root: root, cameraID: 42, path: root},
		{name: "sibling base", root: root, cameraID: 42, path: filepath.Join(root+"other", "42")},
		{name: "nested child", root: root, cameraID: 42, path: filepath.Join(path, "nested")},
		{name: "relative", root: root, cameraID: 42, path: "42"},
		{name: "leading zero", root: root, cameraID: 42, path: filepath.Join(root, "042")},
		{name: "trailing separator", root: root, cameraID: 42, path: path + sep},
		{name: "dot path", root: root, cameraID: 42, path: root + sep + "." + sep + "42"},
		{name: "traversal to own path", root: root, cameraID: 42, path: root + sep + "43" + sep + ".." + sep + "42"},
		{name: "zero id", root: root, path: filepath.Join(root, "0")},
		{name: "negative id", root: root, cameraID: -1, path: filepath.Join(root, "-1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := MatchesCameraRecordingDirectory(tc.root, tc.cameraID, tc.path); got != tc.match {
				t.Fatalf("MatchesCameraRecordingDirectory = %v, want %v", got, tc.match)
			}
		})
	}
}
