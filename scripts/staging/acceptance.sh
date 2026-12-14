#!/bin/bash -p
set -euo pipefail
unset CDPATH

usage() {
    printf '%s\n' \
        'Usage: acceptance.sh [plan [isolated|socket-only] | full | isolated OPTIONS | socket-only OPTIONS]' \
        'Both active modes require --offline-reviewed --cache-home /absolute/cache-home' \
        'and --mysqld /absolute/mysqld. Optional: --tool-path /abs/bin:/abs/sbin:...' \
        'isolated: --run-as UID --namespace-cache-home /absolute/cache-home' \
        '          --playwright /absolute/playwright-core --chromium /absolute/chromium' \
        '          --mediamtx /absolute/mediamtx --coturn-id sha256:<64 lowercase hex>' \
        '          --react-commit <reviewed 40-character HEAD of /opt/zerocams-react>' \
        '          [--backend nft|iptables] (default nft; no fallback)' \
        'socket-only: --disposable-dump /absolute/schema.sql' \
        '             --provenance /absolute/schema.provenance --producer-log /absolute/log' \
        'See docs/staging-acceptance.md for host preparation and evidence limits.'
}

plan() {
    printf '%s\n' \
        'Isolated gates (in order; not a full migration):' \
        '  1. cli-smoke: migrated MySQL + Go accounts, sessions and ICE config' \
        '  2. restore: donor backup, separate restored DB and restored Go HTTP' \
        '  3. react-session: React and same-origin Go login/session E2E' \
        '  4. rtsp-media: packet policy, synthetic RTSP/H.264 and Go fMP4/HLS fixture' \
        '  5. turn-allocation: local UDP Binding, allocation and credential negatives' \
        '  6a. browser-vp8: injected Go WebSocket video' \
        '  6b. browser-opus: injected Go WebSocket video and decoded audio' \
        '  6c. browser-turn: synthetic Pion/Chromium UDP relay media' \
        '  7. motion-photo: injected motion photo flow with disposable migrated MySQL' \
        '  8. notification: socket MySQL and in-process delivery sink' \
        '  9. cluster: private socket MySQL, lease loss and subprocess failover' \
        'Socket-only alternative: reviewed schema export + local socket MySQL and Go auth/ICE smoke only.' \
        'Prerequisites: reviewed inputs and offline disposable Linux host; cached Go 1.26.8/modules,' \
        'local MySQL, and for isolated: local Docker 28+/pinned images, namespace privileges,' \
        'reviewed React/locked dependencies, Node 24, Playwright, Chromium, MediaMTX and firewall tools.' \
        'full=BLOCKED (integrated CLI and worker deployment, end-to-end playback, delivery and failover not verified together)'
}

case "${1:-plan}" in
    plan)
        (( $# <= 2 )) || { usage >&2; exit 2; }
        case "${2:-isolated}" in
            isolated) plan ;;
            socket-only)
                printf '%s\n' \
                    'Socket-only gate: verified disposable schema export, private socket MySQL, and loopback Go/auth/ICE-config smoke.' \
                    'Prerequisites: reviewed dump, sidecar and producer log; offline Linux, nonroot user, Oracle MySQL 8.4.8+, cached Go 1.26.8/modules.' \
                    'No Docker, local Alembic execution, backup/restore prerequisite or isolated-matrix credit.' \
                    'full=BLOCKED (integrated CLI and worker deployment, end-to-end playback, delivery and failover not verified together)'
                ;;
            *) usage >&2; exit 2 ;;
        esac
        ;;
    full) plan >&2; exit 1 ;;
    -h|--help) usage ;;
    isolated|socket-only)
        here=${BASH_SOURCE[0]%/*}
        [[ $here != "${BASH_SOURCE[0]}" ]] || here=.
        here=$(cd -- "$here" && pwd -P)
        umask 077
        exec -c /usr/bin/python3 -I "$here/acceptance.py" "$@"
        ;;
    *) usage >&2; exit 2 ;;
esac
