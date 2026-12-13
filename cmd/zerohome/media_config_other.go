//go:build !linux

package main

import "errors"

func startMediaWorker(int64) (stagingCLIRuntime, error) {
	return nil, errors.New("media worker requires Linux")
}
