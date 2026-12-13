//go:build !linux || !staging_media

package main

import "errors"

var errStagingCLIUnavailable = errors.New("CLI media staging requires a Linux build with the staging_media tag")

func validateStagingCLIConfig(_, _, _, _, _ string) (*stagingCLIConfig, error) {
	return nil, errStagingCLIUnavailable
}

func auditStagingCLIReadiness() error                { return errStagingCLIUnavailable }
func checkStagingCLIScratch(*stagingCLIConfig) error { return errStagingCLIUnavailable }
func reportStagingCLIReady(string) error             { return errStagingCLIUnavailable }

func startStagingCLI(*stagingCLIConfig) (stagingCLIRuntime, error) {
	return nil, errStagingCLIUnavailable
}
