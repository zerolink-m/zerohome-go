// Package motionstore stores motion photo objects locally or in S3-compatible storage.
package motionstore

import (
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	ErrInvalidKey   = errors.New("invalid motion photo key")
	ErrInvalidLimit = errors.New("invalid motion photo size limit")
	ErrTooLarge     = errors.New("motion photo exceeds size limit")
)

// LegacyPhoto is a bounded photo snapshot and its file modification time.
type LegacyPhoto struct {
	Data     []byte
	Modified time.Time
}

// Key constructs motion/<cameraID>/<filename> for the Python motion photo
// layout. Filenames start with an ASCII letter or digit and may also contain
// dots, underscores, and hyphens; hidden temporary names are not valid keys.
func Key(cameraID int64, filename string) (string, error) {
	if cameraID <= 0 || !validFilename(filename) {
		return "", ErrInvalidKey
	}
	return "motion/" + strconv.FormatInt(cameraID, 10) + "/" + filename, nil
}

func validFilename(name string) bool {
	if len(name) == 0 || len(name) > 255 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case i > 0 && (c == '.' || c == '_' || c == '-'):
		default:
			return false
		}
	}
	return true
}

func splitKey(key string) (dir, filename string, err error) {
	prefix, rest, ok := strings.Cut(key, "/")
	if !ok || prefix != "motion" {
		return "", "", ErrInvalidKey
	}
	camera, filename, ok := strings.Cut(rest, "/")
	if !ok || len(camera) > 19 || !validFilename(filename) {
		return "", "", ErrInvalidKey
	}
	id, parseErr := strconv.ParseInt(camera, 10, 64)
	if parseErr != nil || id <= 0 || camera != strconv.FormatInt(id, 10) {
		return "", "", ErrInvalidKey
	}
	return "motion/" + camera, filename, nil
}

func scopedFilename(cameraID int64, key string) (string, error) {
	_, filename, err := splitKey(key)
	if err != nil {
		return "", err
	}
	expected, err := Key(cameraID, filename)
	if err != nil || key != expected {
		return "", ErrInvalidKey
	}
	return filename, nil
}
