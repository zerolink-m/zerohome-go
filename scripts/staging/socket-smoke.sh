#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf '%s\n' \
        "Usage: ${0##*/} [--startup-only TRUSTED_SHA256 | --media TRUSTED_SHA256 | --auth-rollback TRUSTED_SHA256] --disposable-dump /absolute/schema.sql --provenance /absolute/schema.provenance" \
        'Auth rollback: require an independent digest and private loopback namespace; check sessions across pinned Go, HEAD and rollback.' \
        'Media: require an independent digest, private loopback namespace and FFmpeg; run startup then synthetic playback.' \
        'Startup only: require an independent digest; skip auth and ICE fixtures and probes.' \
        'Supply only a reviewed, schema-only export from a verified, freshly migrated disposable database.' \
        'No implicit dump, database connection information, Docker, or custom HTTP bind address is accepted.' \
        'See docs/staging-socket-smoke.md for provenance, export, and host requirements.'
}

die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

if [[ $# == 1 && ( $1 == --help || $1 == -h ) ]]; then usage; exit 0; fi
mode=full
if [[ ${1:-} == --startup-only || ${1:-} == --media || ${1:-} == --auth-rollback ]]; then
    mode=startup
    if [[ $1 == --auth-rollback ]]; then
        mode=rollback
        [[ $# == 6 && -s ${4:-} && -s ${6:-} ]] || { printf '%s\n' 'auth-rollback=BLOCKED: reviewed migrated export, provenance and independent SHA-256 required' >&2; exit 2; }
    elif [[ $1 == --media ]]; then
        mode=media
        [[ $# == 6 && -s ${4:-} && -s ${6:-} ]] || { printf '%s\n' 'ordinary-media=BLOCKED: reviewed migrated export, provenance and independent SHA-256 required' >&2; exit 2; }
    fi
    [[ ${2:-} =~ ^[0-9a-f]{64}$ ]] || die 'Launch gate requires an independently reviewed SHA-256'
    trusted_digest=$2
    shift 2
fi
if [[ $# != 4 || ${1:-} != --disposable-dump || ${3:-} != --provenance ]]; then
    usage >&2
    exit 2
fi
for input in "$2" "$4"; do
    [[ $input == /* && -f $input && ! -L $input && -s $input ]] || die 'Inputs must be explicit, nonempty absolute regular files (not symlinks)'
done

revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
schema=49100_device_activity
source_mysql=8.4.8
[[ $(stat --format=%s -- "$4") -le 4096 ]] || die 'Invalid provenance file size'
mapfile -t provenance < "$4"
[[ ${#provenance[@]} == 7 && ${provenance[0]} == 'format=zerohome-socket-smoke-v1' &&
    ${provenance[1]} == 'source=disposable-clean-alembic-upgrade' &&
    ${provenance[2]} =~ ^image_id=sha256:[0-9a-f]{64}$ &&
    ${provenance[3]} == "image_revision=$revision" &&
    ${provenance[4]} == "mysql_version=$source_mysql" &&
    ${provenance[5]} == "alembic_head=$schema" &&
    ${provenance[6]} =~ ^sha256=([0-9a-f]{64})$ ]] || die 'Provenance does not match the pinned migration source; see docs/staging-socket-smoke.md'
digest=${BASH_REMATCH[1]}
if [[ $mode != full ]]; then
    [[ $trusted_digest == "$digest" ]] || die 'Provenance does not match the independently reviewed SHA-256'
fi

[[ $(uname -s) == Linux ]] || die 'Linux is required'
(( EUID != 0 )) || die 'Run as an ordinary user on a disposable non-production Linux host, not as root'
for tool in mysqld mysql go python3 timeout sha256sum; do
    command -v "$tool" >/dev/null || die "Missing tool: $tool"
done
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../.." && pwd)
module_cache=${GOMODCACHE:-${HOME:?HOME or GOMODCACHE must be set}/go/pkg/mod}
[[ $module_cache == /* && -d $module_cache ]] || die 'Set GOMODCACHE to an absolute, prepopulated Go module cache'

umask 077
work=$(mktemp -d /tmp/zerohome-socket.XXXXXXXX)
go_pid= mysql_pid= passed=0

stop_child() {
    local pid=$1 deadline=$((SECONDS + 20))
    kill -TERM "$pid" 2>/dev/null || :
    while kill -0 "$pid" 2>/dev/null; do
        if (( SECONDS >= deadline )); then
            kill -KILL "$pid" 2>/dev/null || :
            wait "$pid" 2>/dev/null || :
            return 1
        fi
        sleep 0.1
    done
    wait "$pid"
}

cleanup() {
    local rc=$?
    trap - EXIT
    trap '' INT TERM HUP
    if [[ -n $go_pid ]]; then stop_child "$go_pid" || rc=1; fi
    if [[ -n $mysql_pid ]]; then stop_child "$mysql_pid" || rc=1; fi
    rm -rf -- "$work" || rc=1
    if (( rc == 0 && passed == 1 )) && [[ $mode == rollback ]]; then
        printf '%s\n' 'PASS: authenticated binary upgrade and rollback on one disposable socket database; scratch removed.'
    elif (( rc == 0 && passed == 1 )) && [[ $mode == media ]]; then
        printf '%s\n' 'PASS: ordinary Go CLI and media worker startup and authenticated synthetic fMP4/HLS playback only. Full staging remains BLOCKED.'
    elif (( rc == 0 && passed == 1 )) && [[ $mode == startup ]]; then
        printf '%s\n' 'PASS: ordinary Go CLI startup, socket SQL, health and SIGTERM only.'
    elif (( rc == 0 && passed == 1 )); then
        printf '%s\n' 'PASS: disposable socket MySQL and loopback Go/auth/ICE-config smoke only. Full Go staging remains BLOCKED.'
    elif (( rc != 0 )); then
        printf 'Socket smoke failed (scratch path: %s; child logs are private and removed on cleanup).\n' "$work" >&2
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

mkdir -- "$work/data" "$work/home" "$work/tmp" "$work/cache"
# Check the actual copy restored below, not a mutable donor path.
cp -- "$2" "$work/schema.sql"
actual=$(sha256sum < "$work/schema.sql")
[[ ${actual%% *} == "$digest" ]] || die 'Schema SHA-256 does not match the reviewed provenance'

clean() { env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/tmp" LC_ALL=C "$@"; }
if [[ $mode == media ]]; then
    [[ -x /usr/bin/ffmpeg ]] || die 'Media worker requires /usr/bin/ffmpeg'
fi
if [[ $mode == media || $mode == rollback ]]; then
    clean python3 -I -c 'import socket, sys; sys.exit([n for _, n in socket.if_nameindex()] != ["lo"])' || die 'Gate requires a private loopback-only network namespace'
fi
server_version=$(clean mysqld --no-defaults --version)
[[ $server_version != *MariaDB* && $server_version =~ [[:space:]]Ver[[:space:]]8\.4\.([0-9]+)[^0-9] &&
    ${BASH_REMATCH[1]} -ge 8 ]] || die 'Host mysqld must be MySQL 8.4.8 or a newer 8.4 patch release'
# Empty process environments and explicit cache and build settings: do not
# use .env, GOENV, a workspace, VCS lookups, or downloads.
printf '%s\n' 'Building cmd/zerohome offline.'
(
    # This subshell is the left side of ||, so errexit is not reliable here.
    cd -- "$repo" || exit 1
    go_offline() {
        clean timeout --kill-after=5s 300s env GOMODCACHE="$module_cache" GOCACHE="$work/cache" \
            GOMAXPROCS=2 GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off' CGO_ENABLED=0 go "$@"
    }
    [[ $(go_offline env GOVERSION) == go1.26.8 ]] || die 'Go 1.26.8 is required'
    if [[ $mode == rollback ]]; then
        clean python3 -I - "$here/binary-rollback-smoke.py" "$work" "$module_cache" <<'PY'
from pathlib import Path
import runpy, sys
runpy.run_path(sys.argv[1])["socket_build"](Path(sys.argv[2]), sys.argv[3])
PY
        exit $?
    fi
    go_offline build -mod=readonly -trimpath -buildvcs=false -o "$work/zerohome" ./cmd/zerohome || exit 1
    if [[ $mode == media ]]; then
        go_offline build -mod=readonly -trimpath -buildvcs=false -o "$work/zerohome-media-worker" ./cmd/zerohome-media-worker || exit 1
        go_offline test -c -mod=readonly -trimpath -buildvcs=false -o "$work/media.test" ./cmd/zerohome
    fi
) || die 'Offline Go build failed; check the pinned toolchain and local module cache'

socket=$work/mysql.sock
server=(mysqld --no-defaults --persisted-globals-load=OFF --datadir="$work/data" --socket="$socket"
    --pid-file="$work/mysql.pid" --log-error="$work/mysql.log" --tmpdir="$work/tmp"
    --skip-networking --mysqlx=OFF --skip-log-bin --local-infile=OFF --secure-file-priv=NULL)
printf '%s\n' 'Initializing private socket-only MySQL.'
clean timeout --kill-after=5s 120s "${server[@]}" --initialize-insecure >"$work/init.log" 2>&1 || die 'Disposable MySQL initialization failed or timed out'
# Launch long-lived children directly so the recorded PID belongs to the
# process being signalled, not a function wrapper.
env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/tmp" LC_ALL=C "${server[@]}" >"$work/server.log" 2>&1 &
mysql_pid=$!
mysql_local() {
    clean timeout --kill-after=5s 60s mysql --no-defaults --no-login-paths --protocol=SOCKET --socket="$socket" \
        --connect-timeout=2 --local-infile=0 --commands=OFF --binary-mode --batch --skip-column-names "$@"
}

deadline=$((SECONDS + 60))
until [[ -S $socket ]] && mysql_local --user=root --execute='SELECT 1' </dev/null >/dev/null 2>&1; do
    kill -0 "$mysql_pid" 2>/dev/null || die 'Disposable mysqld exited at startup'
    (( SECONDS < deadline )) || die 'Disposable MySQL socket readiness timed out'
    sleep 0.25
done
[[ $(mysql_local --user=root --execute='SELECT @@global.skip_networking, @@global.socket, @@global.datadir' </dev/null) == \
    "1"$'\t'"$socket"$'\t'"$work/data/" ]] || die 'Unexpected MySQL networking mode, socket or datadir'

# Generate accounts only on our private database. The importer can create
# tables, but cannot load data, access files, or change global settings.
mysql_local --user=root <<'SQL'
CREATE DATABASE staging_go CHARACTER SET utf8mb4;
CREATE USER 'smoke_import'@'localhost' IDENTIFIED BY 'staging-only-import';
CREATE USER 'staging_go'@'localhost' IDENTIFIED BY 'staging-only-mysql';
GRANT CREATE, ALTER, INDEX, REFERENCES ON staging_go.* TO 'smoke_import'@'localhost';
GRANT SELECT, INSERT, UPDATE, DELETE ON staging_go.* TO 'staging_go'@'localhost';
SQL
printf '%s\n' 'Restoring the verified schema-only copy.'
mysql_local --user=smoke_import --password=staging-only-import --database=staging_go \
    <"$work/schema.sql" >"$work/import.log" 2>&1 || die 'Schema-only import failed or timed out'

mysql_local --user=root --execute="DROP USER 'smoke_import'@'localhost'"
cli=(env -i PATH="$PATH" HOME="$work/home" TMPDIR="$work/tmp" LC_ALL=C HOST=127.0.0.1 PORT=0
    GOMAXPROCS=2 GOPROXY=off ZEROHOME_APP_VERSION=staging-smoke ZEROHOME_TRUST_PROXY_REAL_IP=0
    ZEROHOME_MYSQL_DSN="staging_go:staging-only-mysql@unix($socket)/staging_go")

# --no-data leaves the revision table empty. The ordinary CLI must refuse
# this database before listening, then accept the same DB with the pinned row.
if [[ $mode != full ]]; then
    binaries=("$work/zerohome")
    if [[ $mode == rollback ]]; then
        binaries=()
        while read -r commit _; do binaries+=("$work/$commit/zerohome"); done <"$work/releases"
        [[ ${#binaries[@]} == 2 ]] || die 'Missing rollback binaries'
    fi
    for binary in "${binaries[@]}"; do
        rc=0
        timeout --kill-after=5s 20s "${cli[@]}" "$binary" >"$work/reject.log" 2>&1 || rc=$?
        [[ $rc == 1 ]] && grep -Fq "does not have the expected Alembic revision $schema" "$work/reject.log" &&
            ! grep -Fq 'zerohome listening on' "$work/reject.log" || die 'CLI did not reject missing schema revision before listening'
    done
    printf '%s\n' 'PASS: Go rejected missing Alembic revision before listening'
else
    cli+=(ZEROHOME_ENABLE_ICE_CONFIG=1)
    mysql_local --user=root --database=staging_go <<'SQL'
INSERT INTO global_settings (\`key\`, value) VALUES
    ('JWT_ALGORITHM', JSON_QUOTE('HS256')),
    ('JWT_SECRET_SESSION', JSON_QUOTE('staging-only-legacy-HS256-signing-key')),
    ('WEBRTC_STUN_SERVER', JSON_QUOTE('stun:turn:3478')),
    ('WEBRTC_TURN_SERVER', JSON_QUOTE('turn:turn:3478')),
    ('WEBRTC_TURNS_SERVER', JSON_QUOTE('')),
    ('WEBRTC_TURN_SECRET', JSON_QUOTE('staging-only-turn-key')),
    ('WEBRTC_TURN_CREDENTIAL_TTL_SECONDS', CAST('60' AS JSON));
SQL
fi
mysql_local --user=root --database=staging_go --execute="INSERT INTO alembic_version (version_num) VALUES ('$schema')"
[[ $(mysql_local --user=root --database=staging_go --execute="SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM alembic_version" </dev/null) == "$schema" ]] || die 'Restored schema revision check failed'

if [[ $mode == rollback ]]; then
    # Keep synthetic bearers and all response data inside one supervisor.
    timeout --kill-after=60s 180s "${cli[@]}" python3 -I - "$here/binary-rollback-smoke.py" "$work" <<'PY' || die 'Authenticated release rehearsal failed'
from pathlib import Path
import runpy, sys
try:
    runpy.run_path(sys.argv[1])["socket_rehearse"](Path(sys.argv[2]))
except Exception as exc:
    sys.exit(f"FAIL: {type(exc).__name__} (response and credentials withheld)")
PY
    passed=1
    exit 0
fi

# Let the kernel assign an unused loopback port without a check/bind race.
"${cli[@]}" "$work/zerohome" >"$work/go.log" 2>&1 &
go_pid=$!
deadline=$((SECONDS + 45))
until listener=$(grep -Eo 'zerohome listening on 127\.0\.0\.1:[0-9]+$' "$work/go.log" 2>/dev/null); do
    kill -0 "$go_pid" 2>/dev/null || die 'Go exited before opening its loopback listener'
    (( SECONDS < deadline )) || die 'Go loopback readiness timed out'
    sleep 0.25
done
[[ $listener =~ ^zerohome\ listening\ on\ 127\.0\.0\.1:([1-9][0-9]{0,4})$ && ${BASH_REMATCH[1]} -le 65535 ]] || die 'Unexpected Go listener address'
port=${BASH_REMATCH[1]}

# Reuse the container harness's assertions without DNS, redirects, proxy
# variables. The startup gate needs no user accounts or tokens.
clean timeout --kill-after=5s 75s python3 -I - "$here/probe.py" "$port" "$mode" <<'PY' || die 'Go loopback HTTP probe failed or timed out'
import http.client
import runpy
import sys

probe, port, mode = sys.argv[1:]

class LoopbackConnection(http.client.HTTPConnection):
    def __init__(self, host, probe_port, *args, **kwargs):
        if (host, probe_port) != ("go-api", 8000):
            raise ValueError("unexpected probe target")
        super().__init__("127.0.0.1", int(port), *args, **kwargs)

http.client.HTTPConnection = LoopbackConnection
if mode != "full":
    runpy.run_path(probe)["check_health"]()
else:
    runpy.run_path(probe, run_name="__main__")
PY

cli_connections() {
    mysql_local --user=root --execute="SELECT COUNT(*) FROM performance_schema.threads WHERE PROCESSLIST_USER='staging_go' AND PROCESSLIST_DB='staging_go'"
}
if [[ $mode != full ]]; then
    [[ $(cli_connections) =~ ^[1-9][0-9]*$ ]] || die 'Missing CLI SQL connection'
fi
kill -0 "$go_pid" 2>/dev/null || die 'Go exited before SIGTERM'
rc=0
stop_child "$go_pid" || rc=$?
go_pid=
(( rc == 0 )) || die 'Go did not exit cleanly on SIGTERM'
if [[ $mode != full ]]; then
    [[ $(cli_connections) == 0 ]] || die 'CLI SQL connection remained after shutdown'
fi
if [[ $mode == media ]]; then
    # Synthetic DML only, using the ordinary application account and real tables.
    mysql_local --user=staging_go --password=staging-only-mysql --database=staging_go <<'SQL'
INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at)
VALUES (7,'A','B','owner@example.test','','user',1,1);
INSERT INTO cams (id,owner,name,enabled,notify,protocol,address,port,path,username,password,updated_at,added_at)
VALUES (42,7,'Synthetic',1,0,'rtsp','127.0.0.1',554,'/live','user','fixture-only',1,1);
INSERT INTO sessions (uid,ua,ip,last_login,last_seen,added_at,updated_at,token_hash)
VALUES (7,'fixture-UA','127.0.0.1',1,UNIX_TIMESTAMP(),1,1,SHA2(REPEAT('c',43),256));
SQL
    (
        cd -- "$work" || exit 1
        clean timeout --kill-after=5s 45s env PATH=/usr/bin GOMAXPROCS=2 ZH_TEST_MEDIA_LAUNCH=1 "$work/media.test" \
            -test.run='^TestMediaLaunch$' -test.v -test.timeout=40s
    ) >"$work/media.log" 2>&1 && grep -q '^--- PASS: TestMediaLaunch ' "$work/media.log" || die 'Ordinary CLI and worker launch, playback or shutdown failed'
    [[ $(cli_connections) == 0 ]] || die 'Media CLI SQL connection remained after shutdown'
fi
passed=1
