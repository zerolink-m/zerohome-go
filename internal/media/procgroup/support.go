package procgroup

import "errors"

// ErrUnsupported is returned when safe pidfd group cleanup is unavailable.
var ErrUnsupported = errors.New("procgroup: safe group cleanup unavailable")
