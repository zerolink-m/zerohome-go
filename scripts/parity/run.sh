#!/usr/bin/env bash
# Launch disposable servers and compare the pinned original with this Go build.
set -euo pipefail

usage() {
    printf 'Usage: %s PYTHON_CHECKOUT [--discovery]\n' "$0"
}
if [[ ${1:-} == --help ]]; then
    usage
    exit 0
fi
if [[ $# -lt 1 || $# -gt 2 || ( $# -eq 2 && $2 != --discovery ) ]]; then
    usage >&2
    exit 2
fi

pin=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
repo=$(cd -- "$(dirname -- "$0")/../.." && pwd)
source=$1
shift
image=${PARITY_PYTHON_IMAGE:-ghcr.io/zerolink-m/zerohome:stable}
startup=${PARITY_STARTUP_SECONDS:-600}

for tool in git tar go docker curl python3; do
    command -v "$tool" >/dev/null || { printf 'Missing prerequisite: %s\n' "$tool" >&2; exit 1; }
done
[[ $startup =~ ^[1-9][0-9]{0,5}$ ]] || { printf 'Invalid PARITY_STARTUP_SECONDS\n' >&2; exit 2; }
git -C "$source" cat-file -e "$pin^{commit}" || {
    printf 'Python checkout must contain commit %s\n' "$pin" >&2
    exit 1
}
image_info=$(docker image inspect --format '{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}}' "$image") || {
    printf 'Local Python dependency image not available: %s (need revision %s)\n' "$image" "$pin" >&2
    exit 1
}
read -r image_id image_revision <<< "$image_info"
if [[ $image_revision != "$pin" ]]; then
    printf 'Image %s has revision %s; expected %s\n' "$image" "$image_revision" "$pin" >&2
    exit 1
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/zerohome-parity.XXXXXX")
container=''
go_pid=''
cleanup() {
    if [[ -n $go_pid ]]; then
        kill "$go_pid" 2>/dev/null || true
        wait "$go_pid" 2>/dev/null || true
    fi
    if [[ -n $container ]]; then
        docker rm -f "$container" >/dev/null || printf 'Could not remove test container %s\n' "$container" >&2
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Export only tracked files at the exact pin, not the working checkout or its .env.
# Mount read-only; the image's non-root user must be able to read the archive.
mkdir -m 755 "$work/source"
(umask 022; git -C "$source" archive "$pin" | tar -xf - -C "$work/source")
(cd -- "$repo" && go build -o "$work/zerohome" ./cmd/zerohome)

container=$(docker run --pull=never --detach --no-healthcheck \
    --mount "type=bind,src=$work/source,dst=/parity-source,readonly" --workdir /parity-source \
    --publish 127.0.0.1::8000 --env PYTHONDONTWRITEBYTECODE=1 --env DB_HOST=127.0.0.1 --env DB_PORT=1 \
    --entrypoint python "$image_id" -m uvicorn app.main:app --lifespan off --host 0.0.0.0 --port 8000)
python_addr=$(docker port "$container" 8000/tcp)
printf 'Python reference: commit %s, dependency image %s\n' "$pin" "$image_id"

# Use a kernel-assigned port and test the CLI's default app version, regardless of the caller's environment.
env -u ZEROHOME_APP_VERSION -u ZEROHOME_MYSQL_DSN HOST=127.0.0.1 PORT=0 "$work/zerohome" >"$work/go.log" 2>&1 &
go_pid=$!

deadline=$((SECONDS + startup))
go_addr=''
while (( SECONDS < deadline )) && kill -0 "$go_pid" 2>/dev/null; do
    go_addr=$(grep -m1 -oE 'zerohome listening on 127\.0\.0\.1:[0-9]+' "$work/go.log" || true)
    go_addr=${go_addr##* }
    [[ -n $go_addr ]] && break
    sleep 0.2
done
ready() {
    local addr=$1
    while (( SECONDS < deadline )); do
        if curl --noproxy '*' --fail --silent --max-time 2 --output /dev/null "http://$addr/v1/health"; then
            return 0
        fi
        [[ $(docker inspect --format '{{.State.Running}}' "$container") == true ]] || return 1
        sleep 0.5
    done
    return 1
}
if [[ -z $go_addr ]] || ! ready "$go_addr" || ! ready "$python_addr"; then
    printf 'Test servers did not become ready (%s seconds allowed); startup logs follow.\n' "$startup" >&2
    grep . "$work/go.log" >&2 || true
    docker logs --tail 50 "$container" >&2 || true
    exit 1
fi
python3 -I "$repo/scripts/parity/compare.py" "http://$python_addr" "http://$go_addr" "$@"
