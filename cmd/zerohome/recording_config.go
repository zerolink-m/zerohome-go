package main

import (
	"fmt"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
)

const recordingRootEnv = "ZEROHOME_RECORDING_ROOT"

func loadRecordingConfig(rawRoot string) (httpapi.MediaConfig, error) {
	config, err := (httpapi.MediaConfig{RecordingRoot: rawRoot}).Resolve()
	if err != nil {
		return httpapi.MediaConfig{}, fmt.Errorf("invalid %s: %w", recordingRootEnv, err)
	}
	return config, nil
}
