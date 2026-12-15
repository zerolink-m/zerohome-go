//go:build !linux

package main

import "errors"

func startMediaWorker(*workerConfig) (stagingCLIRuntime, error) {
	return nil, errors.New("media worker requires Linux")
}
