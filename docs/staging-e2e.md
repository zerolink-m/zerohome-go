# Isolated Go staging

**Full Go end-to-end staging is blocked in this checkout.** `cmd/zerohome` can serve the database-backed API and opt-in ICE configuration. It does not start the media or provider runtimes required to play a camera, relay WebRTC, generate recordings or motion events, or deliver provider actions. MediaMTX and coturn images, FFmpeg in an image, or passing package tests do not supply that missing wiring. Do not start the Python app to fill these gaps and call the result Go parity.

## Run the available smoke

From `/opt/zerohome-go`:

```sh
scripts/staging/run.sh plan   # offline prerequisite and coverage matrix
scripts/staging/run.sh full   # intentionally exits 1 before contacting Docker
scripts/staging/run.sh smoke  # opt-in: creates disposable staging resources
```

`smoke` requires Linux, Bash, GNU `timeout`, a local Docker Engine 28+ supporting isolated internal bridge mode at `/var/run/docker.sock`, Go **1.26.8** with all `go.mod`/`go.sum` dependencies in the local module cache, and these preloaded, trusted images for the host architecture:

| Image | Purpose and checks |
| --- | --- |
| `mysql:8.4.8` | Fresh MySQL on tmpfs, no host ports or reused data. Checks the SQL server version. |
| `alpine:3.23.3` | Runs the current checkout's statically built `cmd/zerohome`, as UID/GID `10001:10001`. |
| `ghcr.io/zerolink-m/zerohome:stable` | Must carry OCI revision `2d9667fa5862e34a8cf7240a017bc40a61cc5a61`. Runs `alembic upgrade head` on the scratch database and provides the Python HTTP probe interpreter. The Python application server is never started. |

The script resolves local image IDs, checks a single Alembic revision `49100_device_activity`, and builds offline; it does not pull or fetch missing dependencies. Only run it on a non-production Docker host. It ignores the caller's Docker context/config, does not source repository or frontend `.env` files, and needs no credentials beyond its fixed throwaway fixtures. There are no published ports, host bind mounts, existing volumes or external provider calls. No MediaMTX or coturn container is started. The probe only connects to `go-api:8000` on the run-specific network. No response bodies or tokens are printed. On completion or a normal signal the script removes the containers, run volumes, internal network, and scratch files it created. After a hard kill or Docker failure, clean up only the exact `zerohome-staging.*` run names (suffixes `-probe`, `-go`, `-migrate`, `-mysql`) and matching network and `/tmp` directory; do not prune or use wildcards.

The smoke asserts Go health and a distinct version marker, registration and login, anonymous denial and authenticated session listing, logout and single-session revocation, and graceful SIGTERM exit. On this host some attempts timed out in Docker before the application started (including while creating the migration container). A timeout is a failed run, not evidence that the Go service passed; the runner reports the Docker subcommand and removes only resources owned by its unique run label. The ICE probe checks the endpoint's auth, fixture URLs, TTL, and HMAC using an unserved `turn` alias. **No STUN binding, TURN allocation, browser login, media decoding, or API parity is claimed.**

## Browser authentication slice (not part of `smoke`)

The separate [browser runner](staging-browser.md) passed with the existing React client, Chromium, a real Go process, and disposable MySQL 8.4.8. It verifies login, persistence across reload, session listing, and logout/revocation. It does not exercise media or complete the full staging gate.

## Frontend preparation (not part of `smoke`)

Build from a reviewed commit in `/opt/zerocams-react`, not from its live working directory or prebuilt `dist` (which can embed non-staging endpoints). Use Node `^22.22.0 || >=24.0.0` and an already populated, trusted npm cache. Export only the specified tracked build inputs after reviewing that they contain no environment files, private assets, or non-staging URLs. Build on a disposable non-production machine with outbound access blocked; point `npm_cache` at a disposable copy of the prepopulated cache rather than at a live user cache.

```sh
# In Bash, with npm_cache already set to an absolute path on the scratch machine:
set -euo pipefail
: "${npm_cache:?set a disposable, prepopulated npm cache path}"
frontend=$(mktemp -d /tmp/zerocams-staging.XXXXXXXX)
mkdir "$frontend/home"
ref=$(git -C /opt/zerocams-react rev-parse HEAD)
git -C /opt/zerocams-react archive "$ref" -- \
  package.json package-lock.json index.html vite.config.js src public | tar -xf - -C "$frontend"
(
  cd "$frontend"
  env -i PATH="$PATH" HOME="$frontend/home" npm_config_userconfig=/dev/null npm_config_globalconfig=/dev/null \
    npm ci --offline --ignore-scripts --no-audit --no-fund --cache "$npm_cache"
  env -i PATH="$PATH" HOME="$frontend/home" npm_config_userconfig=/dev/null npm_config_globalconfig=/dev/null \
    SERVERS='{"strategy":"round-robin","failover":{"enabled":false},"servers":[{"address":"/v1","supported":["http"]}]}' \
    npm run build
)
printf 'Frontend %s built at %s/dist\n' "$ref" "$frontend"
```

For a later browser run, serve that `dist` with SPA fallback and forward `/v1/*` **unchanged** to the isolated Go listener on the same origin. Do not fall back to another backend for `/v1/*` (including 404s). Use a fresh browser profile with no existing PWA service worker or session and no external network access; the HTTP-only pool above does not enable WebSocket playback. Use a separate disposable browser network/VM for this stage; the current smoke intentionally has no browser ingress. Delete the scratch directory and cache copy afterward.

## What must pass before enabling `full`

| Slice | Required evidence against the actual Go executable |
| --- | --- |
| Browser + APIs | Login with a synthetic account, verify the session, create/read a camera and exercise owner vs. unauthorized access in the existing React client. No fallback API or mocked Go responses. |
| RTSP, fMP4 and HLS | Pin a local MediaMTX image and use an FFmpeg test pattern generated inside staging; no cameras from outside the fixture network. Start the Go ingest manager and HLS service from the CLI. Require actual fMP4 data and a Go HLS playlist plus downloadable, decodable segments. Playback straight from MediaMTX is not Go playback. |
| WebRTC and relay | Pin local coturn and configure a throwaway shared secret and a bounded relay port range reachable only inside staging. Require Go signaling and relay wiring, an authenticated TURN allocation, and decoded video with a relay-only ICE policy. An ICE JSON response alone does not count. |
| Recording and motion | Mount per-run writable scratch roots for the Go worker UID. Require recording creation and a Go byte-range `206` with a decodable artifact; trigger a motion event with a changing test pattern and fetch its JPEG through the authenticated Go route. Existing metadata reads do not prove worker or file delivery. |
| Cluster lifecycle | Start disposable Go node identities, observe registration/heartbeat, create a lease assignment, and show that the worker runs and stops when the lease is lost. Read routes and internal worker tests are not runtime evidence. |
| ONVIF, Tuya and notifications | Require Go runtime wiring plus an isolated ONVIF fixture, a local Tuya fixture for request and event handling, and a capture-only notification sink. Verify observable effects and failure handling, not just stored configuration or request-signing helpers. No real devices, cloud endpoints, push recipients or provider credentials. |

Keep this a separate fail-closed gate when the features land: missing config, unavailable/unmounted routes, skipped required checks, and fixture failures must all return nonzero. Connecting to a local media sidecar successfully is not a substitute for observing the effect through Go.
