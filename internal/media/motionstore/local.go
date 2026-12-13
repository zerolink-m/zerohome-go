// Package motionstore stores motion photo objects in a trusted local directory.
package motionstore

import (
	"errors"
	"strconv"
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
