//go:build !linux

package recording

import "context"

// Fail closed where descriptor-relative, no-follow access is not implemented.
type directory struct{}

func (directory) scanCamera(context.Context, int64, func(directory, string) error) error {
	return ErrDirectory
}

func (directory) retentionFile(string) (retentionCandidate, error) {
	return retentionCandidate{}, ErrDirectory
}

func (*statsScan) child(context.Context, directory, string, int) error { return ErrDirectory }

func openDirectory(string) (directory, error)                      { return directory{}, ErrDirectory }
func (directory) close()                                           {}
func (directory) stat(string) (Metadata, error)                    { return Metadata{}, ErrDirectory }
func (directory) walk(context.Context, func(Metadata) error) error { return ErrDirectory }
