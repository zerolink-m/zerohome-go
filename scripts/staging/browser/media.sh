#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'Usage: %s /absolute/path/to/playwright-core /absolute/path/to/chromium\n' "${0##*/}"
    printf '%s\n' 'Runs the tagged synthetic VP8 WebRTC fixture in a Linux loopback-only namespace (no React or downloads).'
}
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
if [[ $# == 1 && ( $1 == --help || $1 == -h ) ]]; then usage; exit 0; fi
if [[ $# != 2 ]]; then usage >&2; exit 2; fi
[[ $1 == /* && -f $1/package.json && $2 == /* && -x $2 ]] || die 'Supply absolute paths to trusted local playwright-core and Chromium (no downloads)'
for tool in go node ip unshare timeout; do
    command -v "$tool" >/dev/null || die "Missing tool: $tool"
done
playwright=$(realpath -- "$1")
chromium=$(realpath -- "$2")
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd -- "$here/../../.."

# Both the offline Go build and the browser run in a fresh network namespace.
# Nothing except loopback is configured; there is no fallback to host networking.
env -i PATH="$PATH" HOME="$HOME" GOENV=off GOWORK=off GOTOOLCHAIN=local \
    GOPROXY=off GOSUMDB=off GOVCS='*:off' CGO_ENABLED=0 \
    timeout --kill-after=5s 180s unshare --net bash -c '
        set -euo pipefail
        ip link set lo up
        export ZEROHOME_BROWSER_MEDIA_DRIVER="$1" ZEROHOME_BROWSER_MEDIA_PLAYWRIGHT="$2" ZEROHOME_BROWSER_MEDIA_CHROMIUM="$3"
        exec go test -mod=readonly -tags=webrtc_fixture -count=1 -timeout=40s -v \
            -run "^TestStagingBrowserWebRTCPlayback$" ./internal/httpapi
    ' _ "$here/media.mjs" "$playwright" "$chromium" \
    || die 'Local WebRTC playback failed; see output above (requires a loopback-only network namespace, cached Go dependencies, and a working local browser)'
