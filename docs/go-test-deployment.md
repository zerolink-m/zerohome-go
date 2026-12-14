# ZeroHome Go: local Docker tests

This image packages `cmd/zerohome` for local tests only. It is not a production deployment or a drop-in replacement for the pinned Python release. It does not run Alembic, bootstrap data, or start Python workers. Health and version responses are smoke checks, not evidence of API or media parity.

## Build and smoke test without MySQL

From the Go checkout root, use Docker with BuildKit. The build needs `golang:1.26.8`, `alpine:3.23.3`, and the modules pinned in `go.mod` and `go.sum`. If they aren't cached, the builder needs access to Docker Hub and the configured Go module proxy/checksum service (or equivalent mirrors). The existing Python ZeroHome image is not a base for this build.

```sh
docker build -t zerohome-go:local-test .
docker run -d --name zerohome-go-test --init --stop-timeout 20 \
  -p 127.0.0.1:18000:8000 zerohome-go:local-test

# Once the server is listening (see docker logs zerohome-go-test):
curl -fsS http://127.0.0.1:18000/v1/health
curl -fsS http://127.0.0.1:18000/v1/version
docker stop zerohome-go-test
docker rm zerohome-go-test
```

Expect `data.status` to be `ok` and `data.version.app` to default to `5.5.2`. The app version is response metadata; `ZEROHOME_APP_VERSION` can override it for tests. `/v1/health` checks HTTP liveness only, not MySQL readiness. The image listens on `0.0.0.0:8000` as UID/GID `10001:10001`; keep port publishing bound to host loopback. `HOST` and `PORT` are container environment overrides. The image does not publish ports on its own.

Ordinary CLI mode also serves `GET /readyz` (empty 200 or 503, not a Cursed API envelope). It requires completed startup, a non-draining service and, if configured, a successful MySQL ping with a one-second context. Without a DSN it covers only the public service. With standalone Telegram enabled, readiness additionally waits for the first successful queue poll, even an empty one. It does not revalidate the schema, continuously monitor queue progress, or check storage, media, message delivery or provider reachability. Staging and inherited media-worker modes do not add this route.

## Explicit opt-ins

- **MySQL-backed routes:** Add `--network <isolated-test-network> --env-file <private-test-env-file>` to the run command only after preparing a disposable MySQL schema separately with the pinned Python Alembic migrations. The env file should be outside the checkout and set `ZEROHOME_MYSQL_DSN` to a test DSN such as `test_user:test_password@tcp(mysql:3306)/test_db`, where `mysql` resolves on the test network (container `127.0.0.1` is not the host). Startup rejects a database without the single Alembic revision `49100_device_activity`. Go verifies that revision but does not migrate. DB-backed handlers can write data; never point them at production or pass real credentials. Without an explicit DSN, only routes not requiring MySQL are available.
- **Trusted proxy headers:** Leave `ZEROHOME_TRUST_PROXY_REAL_IP` unset unless you are explicitly testing with a trusted proxy that overwrites `X-Real-IP` and blocks direct access to the backend. Do not combine that opt-in with direct host port publishing.
- **Internal media tests:** `docker build --target media-test -t zerohome-go:media-test .` adds the original image's digest-pinned FFmpeg/FFprobe 8.0.1 tools (requires `mwader/static-ffmpeg` from Docker Hub if not cached). This does **not** enable camera streaming, HLS, recording, or media workers in the CLI; the current command does not wire up that internal media lifecycle. For any container running an internal media harness, use `--init --stop-timeout 20` as above (`init: true` and a sufficient stop grace period in Compose). Docker's init forwards SIGTERM to the entrypoint and reaps orphaned children; the media harness must still cancel its FFmpeg work and wait for direct children so they can stop gracefully. Keep media test input synthetic and scratch storage writable by UID 10001. `ZEROHOME_TEST_FFMPEG=1` opts in to the Go package tests; it is not a server feature flag.

The `local-test` image was built and smoke-tested in an isolated `--network none` container: UID 10001, both service routes, and normal exit after SIGTERM. This does not verify the optional media image target or a production rollout.

## Standalone worker image

Build separately with BuildKit: `docker build --target media-worker -t zerohome-go:media-worker .` This scratch image runs only `zerohome-media-worker` as `10001:10001` with the same digest-pinned FFmpeg 8.0.1 at `/usr/bin/ffmpeg`. It has no shell, server or listening port. The default `local-test` build needs neither the worker build nor the FFmpeg image.

This is **not a Compose service**. Neither the local Compose stack nor plain `docker run` supplies the three distinct anonymous pipes required at exec: fd 3 for fragmented MP4 input, fd 4 for the sensitive source descriptor and fd 5 for binary output. A trusted supervisor and FD-preserving runtime must arrange them. Do not substitute mounts, arguments or environment variables.

Enforce network isolation (`--network none` or equivalent) at launch; the image cannot enforce it. Use a read-only root and mount a fresh, size-limited tmpfs at `/tmp` owned by `10001:10001` with mode `0700`. Permit `close_range(CLOSE_RANGE_CLOEXEC)`, isolate and reap the process tree, and discard scratch on exit. Follow the [worker pipe and lifecycle contract](media-worker.md) before launching.

## Fallback when base images are unavailable

With Go 1.26.8, the module dependencies available, and `curl`, run the same binary without Docker:

```sh
work=$(mktemp -d)
CGO_ENABLED=0 GOTOOLCHAIN=local go build -mod=readonly -trimpath \
  -buildvcs=false -o "$work/zerohome" ./cmd/zerohome
env -u ZEROHOME_MYSQL_DSN -u ZEROHOME_APP_VERSION HOST=127.0.0.1 PORT=18000 \
  "$work/zerohome" &
pid=$!
# Once the server logs its listening address:
curl -fsS http://127.0.0.1:18000/v1/health
curl -fsS http://127.0.0.1:18000/v1/version
kill -TERM "$pid"
wait "$pid"
rm -rf "$work"
```

To separately exercise subprocess handling using a local FFmpeg build with `libx264` and synthetic input, run `ZEROHOME_TEST_FFMPEG=1 go test -count=1 ./internal/media/...`. The binary smoke test and synthetic FFmpeg tests do not validate the Docker image.
