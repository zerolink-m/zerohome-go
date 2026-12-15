package main

import (
	"context"
	"errors"
	"net/http"
	"os"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

const (
	stagingCLIEnableEnv  = "ZEROHOME_STAGING_CLI_MEDIA"
	stagingCLICameraEnv  = "ZEROHOME_STAGING_CLI_CAMERA_ID"
	stagingCLIScratchEnv = "ZEROHOME_STAGING_CLI_SCRATCH"
)

type stagingCLIConfig struct {
	cameraID int64
	socket   string
	dataDir  string
}

type stagingCLIRuntime interface {
	WaitReady(context.Context) error
	Done() <-chan struct{}
	Err() error
	Close()
	newHandler(context.Context, string, store.Store, httpapi.AuthConfig, httpapi.MediaConfig) (http.Handler, error)
}

func loadStagingCLIConfig(host, port, dsn string) (*stagingCLIConfig, error) {
	enable, hasEnable := os.LookupEnv(stagingCLIEnableEnv)
	cameraID, hasCamera := os.LookupEnv(stagingCLICameraEnv)
	scratch, hasScratch := os.LookupEnv(stagingCLIScratchEnv)
	if !hasEnable && !hasCamera && !hasScratch {
		return nil, nil
	}
	if enable != "1" || cameraID == "" || scratch == "" {
		return nil, errors.New("CLI media staging requires explicit activation, camera ID and scratch directory")
	}
	return validateStagingCLIConfig(host, port, dsn, cameraID, scratch)
}
