#!/usr/bin/env bash
set +x # Do not trace the throwaway secret, even when invoked with bash -x.
set -euo pipefail

usage() {
    printf '%s\n' \
        'Usage: scripts/staging/turn-smoke.sh --image LOCAL_COTURN_REF' \
        'Use a trusted cached Linux coturn image (prefer an immutable image ID).' \
        'Requires local Docker, Go and cached project modules, and openssl.' \
        'No pulls, published ports, external ICE servers, or repository credentials.'
}
if [[ $# == 1 && $1 == --help ]]; then
    usage
    exit 0
fi
if [[ $# != 2 || $1 != --image || -z $2 || $2 == -* ]]; then
    usage >&2
    exit 2
fi

umask 077
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d /tmp/zerohome-turn-smoke.XXXXXXXX)
# Do not use the caller's context, remote host, registry config or proxy settings.
docker_local() {
    env -u DOCKER_CONTEXT -u DOCKER_HOST -u DOCKER_API_VERSION \
        -u DOCKER_TLS -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH \
        docker --config "$work/docker" --host unix:///var/run/docker.sock "$@"
}
cleanup() {
    local status=$? id
    if [[ -s $work/cid ]]; then
        id=$(<"$work/cid")
        if [[ $id =~ ^[0-9a-f]{64}$ ]]; then
            if ! docker_local rm --force --volumes "$id" >/dev/null; then
                printf 'Could not remove the smoke container; inspect/remove only %s.\n' "$id" >&2
                status=1
            fi
        else
            printf 'Unexpected smoke container ID; no Docker resources removed.\n' >&2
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
mkdir -- "$work/docker"

if ! image=$(docker_local image inspect --format '{{.Id}}' -- "$2"); then
    printf 'A locally cached coturn image is required; no pull was attempted.\n' >&2
    exit 1
fi
if [[ ! $image =~ ^sha256:[0-9a-f]{64}$ ]]; then
    printf 'Expected exactly one local coturn image ID.\n' >&2
    exit 1
fi
printf 'Using local coturn image %s\n' "$image"

# Build outside the container using only cached modules. The binary runs in
# coturn's loopback-only network namespace and needs no image toolchain.
(
    cd -- "$repo"
    cp -- go.mod go.sum "$work/"
    XDG_CONFIG_HOME="$work" GOENV=off GOWORK=off GOFLAGS= GOTOOLCHAIN=local \
        GOPROXY=off GOSUMDB=off GONOPROXY=none GOVCS='*:off' GOOS=linux CGO_ENABLED=0 \
        go build -mod=readonly -modfile="$work/go.mod" -o "$work/probe" ./scripts/staging/turn-smoke
)
secret=$(openssl rand -hex 32)
printf '%s\n' \
    'listening-ip=127.0.0.1' 'listening-port=3478' 'relay-ip=127.0.0.1' \
    'min-port=49160' 'max-port=49169' 'realm=turn-smoke.invalid' \
    'use-auth-secret' "static-auth-secret=$secret" \
    'no-cli' 'no-tcp' 'no-tls' 'no-dtls' 'no-tcp-relay' 'no-multicast-peers' \
    'relay-threads=1' 'pidfile=/tmp/turnserver.pid' 'log-file=stdout' \
    >"$work/turnserver.conf"
# The private parent dir remains 0700. Coturn's unprivileged user can read only
# the mounted files, and the probe gets the secret over stdin (not ENV or argv).
chmod 0444 "$work/turnserver.conf"
chmod 0555 "$work/probe"
docker_local create --pull=never --cidfile "$work/cid" \
    --network none --no-healthcheck --log-driver none \
    --cap-drop ALL --cap-add NET_BIND_SERVICE --security-opt no-new-privileges --user 65534:65534 \
    --read-only --tmpfs /tmp:rw,noexec,nosuid,nodev --tmpfs /var/lib/coturn:rw,noexec,nosuid,nodev \
    --mount "type=bind,src=$work/turnserver.conf,dst=/turn-smoke.conf,readonly" \
    --mount "type=bind,src=$work/probe,dst=/turn-smoke,readonly" \
    --entrypoint /usr/bin/turnserver "$image" -c /turn-smoke.conf >/dev/null
id=$(<"$work/cid")
docker_local start "$id" >/dev/null
printf '%s\n' "$secret" | docker_local exec -i "$id" /turn-smoke
