package main

import (
	"context"
	"net/http"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type mediaWorker struct{ *httpapi.CLIMediaPipe }

func startMediaWorker(id int64) (stagingCLIRuntime, error) {
	pipe, err := httpapi.StartMediaWorker(context.Background(), id)
	if err != nil {
		return nil, err
	}
	return mediaWorker{pipe}, nil
}

func (p mediaWorker) newHandler(version string, repo store.Store, auth httpapi.AuthConfig, media httpapi.MediaConfig) (http.Handler, error) {
	return httpapi.NewWithAccountsAndMediaWorker(version, repo, auth, media, p.CLIMediaPipe)
}
