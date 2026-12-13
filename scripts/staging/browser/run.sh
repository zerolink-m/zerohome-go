#!/usr/bin/env bash
set -euo pipefail

usage() { printf 'Usage: %s /absolute/path/to/playwright-core /absolute/path/to/chromium\n' "${0##*/}"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && ( $1 == --help || $1 == -h ) ]]; then usage; exit 0; fi
if [[ $# != 2 ]]; then usage >&2; exit 2; fi
[[ $1 == /* && -f $1/package.json && $2 == /* && -x $2 ]] || die 'Supply absolute paths to trusted local playwright-core and Chromium'
playwright=$(realpath -- "$1")
chromium=$(realpath -- "$2")
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../../.." && pwd)
frontend=/opt/zerocams-react
for tool in docker go git tar node ip unshare nsenter timeout; do
    command -v "$tool" >/dev/null || die "Missing tool: $tool"
done
[[ -S /var/run/docker.sock ]] || die 'Local Docker socket is required'
[[ $(env -i PATH="$PATH" node -p 'process.versions.node.split(".")[0]') == 24 ]] || die 'Node 24 is required'
[[ -f $frontend/node_modules/vite/bin/vite.js ]] || die 'Trusted installed React dependencies are missing; no installs are attempted'
unshare --net true || die 'Permission to create network namespaces is required'

umask 077
work=$(mktemp -d /tmp/zerohome-browser.XXXXXXXX)
name=${work##*/}
mkdir -m 700 -- "$work"/{docker,home,frontend}
dkr_for() {
    local duration=$1
    shift
    env -i PATH="$PATH" timeout --kill-after=5s "$duration" docker \
        --config "$work/docker" --host unix:///var/run/docker.sock "$@"
}
dkr() { dkr_for 180s "$@"; }
network= mysql_id= go_id= migrate_id=
cleanup() {
    local rc=$? id suffix
    trap - EXIT
    set +e
    if [[ -n "$network" ]]; then
        for suffix in go migrate mysql; do
            # A timed-out create may have reached Docker without returning its ID.
            id=$(dkr ps -aq --filter "name=^/${name//./[.]}-${suffix}$") || rc=1
            if [[ -n "$id" ]]; then dkr rm -fv "$id" >/dev/null || rc=1; fi
        done
    fi
    if [[ -n "$network" ]]; then dkr network rm "$network" >/dev/null || rc=1; fi
    rm -rf -- "$work" || rc=1
    if (( rc == 0 )); then
        printf '%s\n' 'PASS: isolated React/Go browser login and session E2E (no media).'
    else
        printf 'Browser staging failed (run prefix: %s).\n' "$name" >&2
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

engine=$(dkr version --format '{{.Server.Version}}') || die 'Local Docker daemon is unavailable'
[[ $engine =~ ^([0-9]+)\. && ${BASH_REMATCH[1]} -ge 28 ]] || die 'Docker Engine 28+ is required'
image_id() { dkr image inspect --format '{{.Id}}' "$1" || die "Missing local image: $1 (no pulls)"; }
mysql_image=$(image_id mysql:8.4.8)
alpine_image=$(image_id alpine:3.23.3)
migration_image=$(image_id ghcr.io/zerolink-m/zerohome:stable)
revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
schema=49100_device_activity
[[ $(dkr image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$migration_image") == "$revision" ]] \
    || die "Migration image must have revision $revision"
arch=$(dkr image inspect --format '{{.Architecture}}' "$alpine_image")
case "$arch" in amd64|arm64) ;; *) die 'Unsupported Alpine image architecture' ;; esac

ref=$(git -C "$frontend" rev-parse HEAD)
inputs=(package.json package-lock.json index.html vite.config.js src public)
# Only known build inputs from a reviewed commit; never copy live .env or dist.
if git -C "$frontend" ls-tree -r "$ref" -- "${inputs[@]}" | grep -E '^120000 |[[:space:]/]\.(env([./]|$)|npmrc$)' >/dev/null; then
    die 'Frontend build inputs contain an environment file or symlink'
fi
git -C "$frontend" archive "$ref" -- "${inputs[@]}" | tar -xf - -C "$work/frontend"
cp -a -- "$frontend/node_modules" "$work/frontend/"
(
    cd -- "$work/frontend"
    # Check installed versions against the clean lock and use Vite directly, without npm.
    env -i PATH="$PATH" HOME="$work/home" timeout --kill-after=5s 120s unshare --net node "$here/build.mjs"
) || die 'Offline React build failed; check trusted installed dependencies against the lock'
printf 'Built clean React commit %s with a same-origin HTTP-only API pool.\n' "$ref"
(
    cd -- "$repo"
    env -i PATH="$PATH" HOME="$HOME" GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off' \
        CGO_ENABLED=0 GOOS=linux GOARCH="$arch" timeout --kill-after=5s 180s unshare --net bash -c '
        [[ $(go env GOVERSION) == go1.26.8 ]] && go build -mod=readonly -trimpath -buildvcs=false -o "$1" ./cmd/zerohome
    ' _ "$work/zerohome"
) || die 'Offline Go build failed; Go 1.26.8 and cached modules are required'

network=$(dkr network create --driver bridge --internal --ipv6=false \
    --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "$name")
[[ $(dkr network inspect --format '{{.Internal}} {{.EnableIPv6}} {{index .Options "com.docker.network.bridge.gateway_mode_ipv4"}}' "$network") == 'true false isolated' ]] \
    || die 'Docker did not configure an internal isolated bridge'
mysql_id=$(dkr_for 600s create --pull=never --name "$name-mysql" --network "$network" --network-alias mysql \
    --no-healthcheck --tmpfs /var/lib/mysql:rw,size=768m \
    -e MYSQL_ROOT_PASSWORD=browser-only-root -e MYSQL_INITDB_SKIP_TZINFO=1 \
    -e MYSQL_DATABASE=staging_browser -e MYSQL_USER=staging_browser -e MYSQL_PASSWORD=browser-only-mysql "$mysql_image") \
    || die 'Could not create disposable MySQL from the local image'
dkr start "$mysql_id" >/dev/null || die 'Could not start disposable MySQL'
mysql() {
    dkr exec -i -e MYSQL_PWD=browser-only-root "$mysql_id" mysql -uroot --batch --skip-column-names "$@"
}
deadline=$((SECONDS + 300))
until mysql --host=127.0.0.1 --connect-timeout=2 --execute='SELECT 1' </dev/null >/dev/null 2>&1; do
    [[ $(dkr inspect --format '{{.State.Running}}' "$mysql_id") == true ]] || die 'Disposable MySQL exited'
    (( SECONDS < deadline )) || die 'Disposable MySQL readiness timed out'
    sleep 1
done
[[ $(mysql --execute='SELECT VERSION()' </dev/null) == 8.4.8 ]] || die 'Expected MySQL 8.4.8'
migrate_id=$(dkr_for 600s create --pull=never --name "$name-migrate" --network "$network" --no-healthcheck \
    -e DB_HOST=mysql -e DB_NAME=staging_browser -e DB_USER=staging_browser -e DB_PASSWORD=browser-only-mysql \
    "$migration_image" alembic upgrade head)
dkr_for 600s start -a "$migrate_id" >/dev/null 2>&1 || die 'Disposable migration failed or timed out'
[[ $(dkr inspect --format '{{.State.ExitCode}}' "$migrate_id") == 0 ]] || die 'Disposable migration exited nonzero'
[[ $(mysql staging_browser --execute="SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM alembic_version" </dev/null) == "$schema" ]] \
    || die "Expected exactly one Alembic revision: $schema"

marker=$name
go_id=$(dkr create --pull=never --name "$name-go" --network "$network" --no-healthcheck \
    --init --stop-timeout 20 --user 10001:10001 --cap-drop ALL \
    -e HOST=127.0.0.1 -e PORT=8000 -e "ZEROHOME_APP_VERSION=$marker" -e ZEROHOME_TRUST_PROXY_REAL_IP=0 \
    -e ZEROHOME_LEGACY_SESSION_SECRET=browser-only-legacy-HS256-signing-key -e ZEROHOME_LEGACY_SESSION_ALGORITHM=HS256 \
    -e 'ZEROHOME_MYSQL_DSN=staging_browser:browser-only-mysql@tcp(mysql:3306)/staging_browser' \
    --entrypoint /zerohome "$alpine_image")
chmod 0755 "$work/zerohome"
dkr cp "$work/zerohome" "$go_id:/zerohome"
dkr start "$go_id" >/dev/null
pid=$(dkr inspect --format '{{.State.Pid}}' "$go_id")
[[ $pid =~ ^[1-9][0-9]*$ ]] || die 'Disposable Go process is not running'
go_net=$(readlink "/proc/$pid/ns/net") || die 'Could not identify the Go network namespace'
host_net=$(readlink /proc/self/ns/net) || die 'Could not identify the current network namespace'
[[ $go_net != "$host_net" ]] || die 'Expected a separate network namespace for the Go container'
# Enter only the disposable container's network namespace. The driver uses local
# files and the loopback Go port; Chromium has no host network or published ports.
env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/home" timeout --kill-after=10s 120s nsenter --target "$pid" --net \
    bash -c 'set -e; v4=$(ip -4 route show default); v6=$(ip -6 route show default); [[ -z $v4 && -z $v6 ]]; exec node "$@"' \
    _ "$here/session.mjs" "$work/frontend/dist" "$marker" "$playwright" "$chromium" \
    || die 'Browser session checks failed, timed out, or the namespace was not isolated'
dkr stop --time 20 "$go_id" >/dev/null
[[ $(dkr inspect --format '{{.State.ExitCode}}' "$go_id") == 0 ]] || die 'Go did not shut down cleanly'
