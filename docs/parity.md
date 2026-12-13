# Service route parity

The reference is the original Python ZeroHome at commit
`2d9667fa5862e34a8cf7240a017bc40a61cc5a61` (app `5.5.2`, API `v1`,
CursedAPI protocol `1.2`). The harness compares real HTTP responses from that
application with responses from `go build ./cmd/zerohome`. It does not use a
stand-in Python server or compare against a hand-written expected envelope.

## Run in a test environment

From the Go checkout, with Git, Go, Python 3, curl, Docker, the Python source
checkout, and the matching Python image already local:

```sh
scripts/parity/run.sh /path/to/zerohome-python
scripts/parity/run.sh /path/to/zerohome-python --discovery
```

The runner exports the pinned Git object from the supplied checkout, so its
working tree, untracked files and `.env` are not used. It verifies the local
image's `org.opencontainers.image.revision` against the full pin, resolves the
tag to an image ID, and mounts the archive read-only. By default it uses
`ghcr.io/zerolink-m/zerohome:stable`; override with `PARITY_PYTHON_IMAGE` if
`stable` has moved. The observed image was
`sha256:694b7d2357b2ed231f5f405d9e1a19e2e46c9e266d16acf83d62436fb2d13928`.
The runner never pulls an image or reuses a running container.

The image provides the original Python dependencies and native libraries. In
the test host's Python 3.14 environment, FastAPI, Uvicorn, CursedAPI, SQLAlchemy,
asyncmy, OpenCV, Argon2, Pulsar, and aiortc were absent. The matching image
supplied `cursedapi-server==0.2.0`, `fastapi==0.162.0`, `uvicorn==0.54.0`, and
`asyncmy==0.2.17`. With `--lifespan off`, Uvicorn imports and serves the real
`app.main:app`, but skips initialization and background workers that need a
configured database. This tests the real routing, middleware, and response
serialization, **not** production startup, database behavior, or other routes.

Both servers are reached through ephemeral loopback ports. The Go process uses
`HOST=127.0.0.1 PORT=0` and deliberately unsets `ZEROHOME_APP_VERSION` and
`ZEROHOME_MYSQL_DSN` to check the default version without using a database.
Allow up to 600 seconds for readiness (`PARITY_STARTUP_SECONDS` to adjust);
importing the original's native packages can take a few minutes on a cold image. The runner prints startup logs on failure and cleans up its own
container, Go process and scratch directory on exit.

To compare two already-running **test** instances without launching either:

```sh
python3 -I scripts/parity/compare.py http://127.0.0.1:18080 http://127.0.0.1:18081 --discovery
```

This mode does not verify how either instance was built or launched; the
caller must establish the Python revision separately.

## Comparison contract

- The default suite sends `GET /v1/health` and `GET /v1/version`.
- `--discovery` additionally sends plain `OPTIONS` and browser-style `OPTIONS`
  (with `Origin`, `Access-Control-Request-Method`, and
  `Access-Control-Request-Headers`) to both paths, then fetches both advertised
  `/v1/_cursed/schema/v1/...` documents. The pinned app responds to preflight
  with CursedAPI discovery and does not send `Access-Control-*` headers.
- Each response must be HTTP 200 with a JSON success envelope. The harness
  compares the whole JSON structure after removing validated per-request
  metadata values (request ID, generation time and duration). JSON object key
  order and wire formatting do not matter; array order and stable field values
  do.
- It compares content type, cache headers, CursedAPI headers, `Allow`, `Vary`
  and CORS headers. Request IDs must be unique UUIDv4s matching the metadata;
  durations, generation time and rate-limit remaining/reset are checked for
  shape and range, not compared across independent clock/bucket states. The
  advertised schema URL must be correct for each origin before origin
  normalization. Transport headers such as `Date`, `Server`, and
  `Content-Length` are not parity requirements.

Mismatches produce a unified diff or a per-side validation error and a nonzero
exit status.

## Verification

The full `run.sh ... --discovery` run passed all eight cases against the pinned
Python source and the local Go build. A separate run with a deliberately
changed `ZEROHOME_APP_VERSION` on Go passed health and failed version with a
field-level diff. The harness uses Python's standard library for HTTP and JSON;
it does not install or invoke `boracomet/go-anything`.

For the independent `go-anything` HTTP recording/replay check, install the pinned tool and run:

```sh
go install github.com/boracomet/go-anything/cmd/go-anything@v0.3.0
scripts/parity/go-anything.sh /path/to/zerohome-python "$(go env GOPATH)/bin/go-anything"
```

This also passed 8/8 on the public service slice. It does not cover MySQL,
user authentication, or the full application startup.
