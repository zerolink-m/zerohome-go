//go:build !linux

package recording

func openFile(string, string) (File, error) { return File{}, ErrDirectory }
