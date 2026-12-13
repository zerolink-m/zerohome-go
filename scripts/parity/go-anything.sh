#!/usr/bin/env bash
# Optional v0.3.0 app recording of exactly the public service cases in run.sh --discovery.
set -euo pipefail

usage() {
    printf 'Usage: %s PYTHON_CHECKOUT GO_ANYTHING_BINARY\n' "$0"
    printf 'Requires a Linux go-anything v0.3.0 binary that runs in the pinned Python image.\n'
    printf 'Requires local Go dependencies, Docker, and the pinned Python image (PARITY_PYTHON_IMAGE).\n'
}
if [[ ${1:-} == --help ]]; then usage; exit 0; fi
if [[ $# != 2 ]]; then usage >&2; exit 2; fi

pin=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
here=$(cd -- "$(dirname -- "$0")" && pwd)
repo=$(cd -- "$here/../.." && pwd)
image=${PARITY_PYTHON_IMAGE:-ghcr.io/zerolink-m/zerohome:stable}
startup=${PARITY_STARTUP_SECONDS:-600}
for tool in git tar go docker realpath; do
    command -v "$tool" >/dev/null || { printf 'Missing prerequisite: %s\n' "$tool" >&2; exit 1; }
done
[[ $startup =~ ^[1-9][0-9]{0,5}$ ]] || { printf 'Invalid PARITY_STARTUP_SECONDS\n' >&2; exit 2; }
binary=$(realpath -e -- "$2")
[[ -f $binary && -x $binary ]] || { printf 'Expected an executable go-anything binary\n' >&2; exit 2; }
# --version prints 0.0.0-dev for the v0.3.0 go install build. Verify the embedded module instead.
GOTOOLCHAIN=local go version -m "$binary" | grep -Eq '^\s*mod\s+github.com/boracomet/go-anything\s+v0\.3\.0\s+h1:BfMC4t2lBfM/G9NYfA\+jpYD5s8i4dzp7b2slT5QdlGU=$' || {
    printf 'Use go install github.com/boracomet/go-anything/cmd/go-anything@v0.3.0\n' >&2
    exit 1
}
git -C "$1" cat-file -e "$pin^{commit}"
image_info=$(docker image inspect --format '{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}} {{.Os}} {{.Architecture}}' "$image")
read -r image_id image_revision os arch <<< "$image_info"
[[ $image_revision == "$pin" && $os == linux ]] || {
    printf 'Local Python image must be Linux and have revision %s\n' "$pin" >&2
    exit 1
}

work=$(mktemp -d "${TMPDIR:-/tmp}/zerohome-go-anything.XXXXXX")
cleanup() {
    if [[ -s $work/cid ]]; then
        local cid
        read -r cid < "$work/cid" || true
        if [[ $cid =~ ^[a-f0-9]{64}$ ]] && docker container inspect "$cid" >/dev/null 2>&1; then
            docker rm -f -v "$cid" >/dev/null || printf 'Could not remove test container %s\n' "$cid" >&2
        fi
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -m 755 "$work/source"
(umask 022; git -C "$1" archive "$pin" | tar -xf - -C "$work/source")
(cd -- "$repo" && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local \
    go build -o "$work/zerohome" ./cmd/zerohome)

printf 'Python reference: commit %s, dependency image %s\n' "$pin" "$image_id"
# All recording and replay files live in the container. No host ports, Docker socket,
# credentials, repository writes, or remote service origins are available to the test.
docker run --rm --init --pull=never --network none --no-healthcheck --cap-drop ALL \
    --security-opt no-new-privileges --cidfile "$work/cid" \
    --mount "type=bind,src=$work/source,dst=/parity-source,readonly" \
    --mount "type=bind,src=$work/zerohome,dst=/parity-go,readonly" \
    --mount "type=bind,src=$binary,dst=/parity-tool,readonly" \
    --mount "type=bind,src=$here/go-anything.py,dst=/parity.py,readonly" \
    --env "PARITY_STARTUP_SECONDS=$startup" --env DB_HOST=127.0.0.1 --env DB_PORT=1 \
    --workdir /tmp --entrypoint python "$image_id" -I /parity.py
