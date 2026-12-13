#!/usr/bin/env bash
set +x # Keep the throwaway TURN secret out of shell tracing.
set -euo pipefail

usage() {
    printf '%s\n' \
        'Usage: turn-media.sh LOCAL_COTURN_REF /absolute/path/to/playwright-core /absolute/path/to/chromium' \
        'Requires local Docker, root or equivalent Linux namespace permissions, and cached Go modules.' \
        'Use trusted cached tools/image; no pulls, published ports, external ICE, or devices.'
}
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && ( $1 == --help || $1 == -h ) ]]; then usage; exit 0; fi
if [[ $# != 3 || -z $1 || $1 == -* ]]; then usage >&2; exit 2; fi
[[ $2 == /* && -f $2/package.json && $3 == /* && -x $3 ]] || die 'Supply absolute paths to local playwright-core and Chromium'
for tool in docker go node nsenter unshare timeout setpriv openssl; do
    command -v "$tool" >/dev/null || die "Missing tool: $tool"
done
playwright=$(realpath -- "$2")
chromium=$(realpath -- "$3")
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd -- "$here/../../.."

umask 077
work=$(mktemp -d /tmp/zerohome-turn-media.XXXXXXXX)
runner=
docker_local() {
    env -i PATH="$PATH" HOME="$work" docker --config "$work/docker" --host unix:///var/run/docker.sock "$@"
}
cleanup() {
    local status=$? id
    trap '' INT TERM HUP
    if [[ -n $runner ]]; then
        kill -TERM "$runner" 2>/dev/null || true
        wait "$runner" 2>/dev/null || true
    fi
    if [[ -s $work/cid ]]; then
        id=$(<"$work/cid")
        if [[ ! $id =~ ^[0-9a-f]{64}$ ]]; then
            printf 'Unexpected container ID; no Docker resources removed.\n' >&2
            status=1
        elif ! docker_local rm --force --volumes "$id" >/dev/null; then
            printf 'Could not remove the fixture container; remove only %s.\n' "$id" >&2
            status=1
        fi
    fi
    rm -rf -- "$work" || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
mkdir -- "$work/docker" "$work/home"

image=$(docker_local image inspect --format '{{.Id}}' -- "$1") || die 'Local coturn image required; no pull was attempted'
[[ $image =~ ^sha256:[0-9a-f]{64}$ ]] || die 'Expected exactly one cached image ID'
cp -- go.mod go.sum "$work/"
env -i PATH="$PATH" HOME="$HOME" GOENV=off GOWORK=off GOTOOLCHAIN=local \
    GOPROXY=off GOSUMDB=off GOVCS='*:off' CGO_ENABLED=0 \
    timeout --kill-after=5s 180s unshare --net go test -c -mod=readonly -modfile="$work/go.mod" \
        -tags=webrtc_fixture -o "$work/fixture.test" ./internal/httpapi

# Relay-to-relay permissions must allow loopback in this namespace. Never
# use allow-loopback-peers on a coturn listener reachable from outside it.
secret=$(openssl rand -hex 32)
printf '%s\n' \
    'listening-ip=127.0.0.1' 'listening-port=3478' 'relay-ip=127.0.0.1' \
    'min-port=49160' 'max-port=49169' 'realm=turn-media.invalid' \
    'use-auth-secret' "static-auth-secret=$secret" \
    'no-cli' 'no-tcp' 'no-tls' 'no-dtls' 'no-tcp-relay' 'no-multicast-peers' \
    'allow-loopback-peers' 'relay-threads=1' 'pidfile=/tmp/turnserver.pid' 'log-file=stdout' \
    >"$work/turnserver.conf"
chmod 0444 "$work/turnserver.conf"
docker_local create --pull=never --cidfile "$work/cid" \
    --network none --no-healthcheck --log-driver none \
    --cap-drop ALL --cap-add NET_BIND_SERVICE --security-opt no-new-privileges --user 65534:65534 \
    --read-only --tmpfs /tmp:rw,noexec,nosuid,nodev --tmpfs /var/lib/coturn:rw,noexec,nosuid,nodev \
    --mount "type=bind,src=$work/turnserver.conf,dst=/turn-media.conf,readonly" \
    --entrypoint /usr/bin/turnserver "$image" -c /turn-media.conf >/dev/null
id=$(<"$work/cid")
docker_local start "$id" >/dev/null
pid=$(docker_local inspect --format '{{.State.Pid}}' "$id")
[[ $pid =~ ^[1-9][0-9]*$ ]] || die 'Could not identify the coturn network namespace'

# Enter coturn's network-none namespace (no host networking fallback). A
# separate PID namespace also reaps Node/Chromium if the test is interrupted.
# Do not route Chromium's D-Bus requests to host services. Give the Go test
# the secret via stdin, not through arguments or environment.
env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/home" XDG_RUNTIME_DIR="$work/home" \
    DBUS_SYSTEM_BUS_ADDRESS="unix:path=$work/home/no-bus" DBUS_SESSION_BUS_ADDRESS="unix:path=$work/home/no-bus" \
    ZEROHOME_TURN_MEDIA_DRIVER="$here/turn-media.mjs" \
    ZEROHOME_TURN_MEDIA_PLAYWRIGHT="$playwright" ZEROHOME_TURN_MEDIA_CHROMIUM="$chromium" \
    timeout --kill-after=5s 50s nsenter --net="/proc/$pid/ns/net" \
        unshare --pid --fork --kill-child --mount-proc \
        setpriv --no-new-privs --bounding-set=-all \
        "$work/fixture.test" -test.count=1 -test.timeout=40s -test.v -test.run='^TestStagingBrowserTURNMedia$' \
    <<<"$secret" &
runner=$!
unset secret
wait "$runner" || die 'TURN media fixture failed; see output above'
runner=
