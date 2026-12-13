//go:build !linux

package motionstore

import "errors"

var errUnsupported = errors.New("local motion photo storage requires Linux")

type Local struct{}

func Open(string, int64) (*Local, error)                    { return nil, errUnsupported }
func (*Local) Close() error                                 { return nil }
func (*Local) GetScoped(int64, string) ([]byte, error)      { return nil, errUnsupported }
func (*Local) GetLegacy(int64, string) (LegacyPhoto, error) { return LegacyPhoto{}, errUnsupported }
