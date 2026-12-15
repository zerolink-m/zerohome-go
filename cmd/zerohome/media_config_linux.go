package main

import (
	"context"
	"net/http"

	"github.com/zerolink-m/zerohome-go/internal/httpapi"
	"github.com/zerolink-m/zerohome-go/internal/store"
)

type mediaWorker struct{ *httpapi.CLIMediaPipe }

func startMediaWorker(cfg *workerConfig) (stagingCLIRuntime, error) {
	if cfg.cameras != nil {
		group, err := httpapi.StartStandalonePipes(cfg.cameras)
		if err != nil {
			return nil, err
		}
		return multiWorker{group}, nil
	}
	id := cfg.single
	pipe, err := httpapi.StartMediaWorker(context.Background(), id)
	if err != nil {
		return nil, err
	}
	return mediaWorker{pipe}, nil
}

func (p mediaWorker) newHandler(_ context.Context, version string, repo store.Store, auth httpapi.AuthConfig, media httpapi.MediaConfig) (http.Handler, error) {
	return httpapi.NewWithAccountsAndMediaWorker(version, repo, auth, media, p.CLIMediaPipe)
}

type multiWorker struct{ *httpapi.StandalonePipes }

func (p multiWorker) newHandler(ctx context.Context, version string, repo store.Store, auth httpapi.AuthConfig, media httpapi.MediaConfig) (http.Handler, error) {
	return p.Handler(ctx, version, repo, auth, media)
}
