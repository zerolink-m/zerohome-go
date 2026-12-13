//go:build !linux

package identity

import "errors"

var errUnsupported = errors.New("secure node identity storage is only supported on Linux")

func read(string) (Identity, error)              { return Identity{}, errUnsupported }
func provision(string, string) (Identity, error) { return Identity{}, errUnsupported }

func markRegistered(string, Identity) error { return errUnsupported }
