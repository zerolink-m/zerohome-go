#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf '%s\n' \
        'Usage: cli-media.sh [plan | run --offline-reviewed --run-as UID --module-cache /ABS/DIR' \
        '        --go /ABS/GO --mysqld /ABS/MYSQLD --mysql /ABS/MYSQL --mysql-share /ABS/DIR' \
        '        --ffmpeg /ABS/FFMPEG --ffprobe /ABS/FFPROBE --mediamtx /ABS/MEDIAMTX --backend nft|iptables' \
        '        --disposable-dump /ABS/SCHEMA.SQL --provenance /ABS/SIDECAR --producer-log /ABS/LOG' \
        '        [--browser-node /ABS/NODE --browser-playwright /ABS/PLAYWRIGHT-CORE --browser-chromium /ABS/chrome' \
        '         [--browser-fixture-aac]]]' \
        'Standalone positive CLI media gate; does not change isolated/full staging.' \
        'Supply all three browser inputs to also require rendered fMP4 on the pinned React live page.' \
        'Add --browser-fixture-aac for synthetic AVC+AAC; the default AVC-only fixture diagnoses the current MSE incompatibility.' \
        'Browser mode uses local lock-matched React dependencies; no downloads or default Docker daemon.' \
        'Use a reviewed disposable Linux host with outbound blocked, a dedicated nonroot UID,' \
        'pinned local binaries (use resolved paths), offline Go 1.26.8 cache and a reviewed disposable schema export.' \
        'Review the donor producer log and schema using docs/staging-socket-smoke.md before opting in.' \
        'Fresh loopback-only app namespace, socket-only MySQL, isolated RTSP worker and one anonymous pipe.' \
        'Requires the dedicated cli-media launcher mode; no workload-log or direct RTSP fallback.' \
        'Run the destructive failure scenarios separately; this entry point never reports full staging PASS.'
}
case ${1:-plan} in
    plan|-h|--help) (( $# <= 1 )) || exit 2; usage ;;
    run)
        shift
        if [[ ! -x /usr/bin/python3 ]]; then
            printf '%s\n' 'cli-media=BLOCKED: /usr/bin/python3 is required; full=BLOCKED' >&2
            exit 2
        fi
        here=$(cd -- "${BASH_SOURCE[0]%/*}" && pwd -P)
        exec /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C \
            /usr/bin/python3 -I -S "$here/cli-media-supervisor.py" "$@"
        ;;
    *) usage >&2; exit 2 ;;
esac
