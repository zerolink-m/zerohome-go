#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'Usage: %s [plan|smoke|full]\n' "${0##*/}"
    printf '%s\n' '  plan   Print the prerequisite and coverage matrix (default; offline)' \
        '  smoke  Run only the isolated Go/MySQL/auth/ICE-config smoke' \
        '  full   Fail closed until the full Go stack is wired and verifiable'
}

matrix() {
    printf '%-24s %-20s %s\n' 'FEATURE' 'CURRENT HARNESS' 'PREREQUISITE / BLOCKER' \
        'Go + MySQL' 'SMOKE' 'Go 1.26.8, cached modules, local Alpine 3.23.3, MySQL 8.4.8, pinned migration image' \
        'Accounts + sessions' 'SMOKE' 'Disposable migrated schema; registration, login, owner session list, logout and revocation' \
        'ICE config' 'SMOKE (JSON only)' 'Opt-in Go endpoint; validates synthetic STUN/TURN config and HMAC; no STUN binding or TURN allocation' \
        'React browser flows' 'NOT EXERCISED' 'Clean /opt/zerocams-react build, isolated browser and same-origin /v1 proxy to Go' \
        'RTSP/fMP4 + HLS' 'BLOCKED' 'Synthetic FFmpeg publisher + local MediaMTX; Go CLI does not create stream manager or local HLS service' \
        'WebRTC + relay' 'BLOCKED' 'Local coturn + forced relay browser playback; no Go CLI signaling/relay runtime' \
        'Recording + motion' 'BLOCKED' 'Opt-in delivery of existing MP4 is available; recording generation, motion photos and workers are not wired' \
        'Cluster workers' 'BLOCKED' 'Disposable node identities and leases; Go CLI does not start node registration/heartbeat/worker runtime' \
        'ONVIF, Tuya, push' 'BLOCKED' 'Local fixtures/sinks; no Go CLI provider lifecycle/transport wiring (helpers and settings are not delivery)'
}

die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

if (( $# > 1 )); then usage >&2; exit 2; fi
case "${1:-plan}" in
    plan) matrix; exit 0 ;;
    -h|--help) usage; exit 0 ;;
    full) matrix >&2; die 'Full Go staging is blocked; smoke results cannot satisfy it. No resources started.' ;;
    smoke) ;;
    *) usage >&2; exit 2 ;;
esac

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../.." && pwd)
for tool in docker go timeout; do command -v "$tool" >/dev/null || die "Missing tool: $tool"; done
[[ -S /var/run/docker.sock ]] || die 'A local Docker socket is required at /var/run/docker.sock'
revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
schema=49100_device_activity
work=$(mktemp -d /tmp/zerohome-staging.XXXXXXXX)
name=${work##*/}
mkdir -m 700 -- "$work/docker"
# Do not use the caller's Docker context, config, credential helpers, or proxy settings.
dkr_for() {
    local duration=$1
    shift
    local rc=0
    env -i PATH="$PATH" timeout --kill-after=5s "$duration" docker \
        --config "$work/docker" --host unix:///var/run/docker.sock "$@" || rc=$?
    if [[ $rc == 124 || $rc == 137 ]]; then
        printf 'Docker command %s exceeded its %s budget.\n' "${1:-unknown}" "$duration" >&2
    fi
    return "$rc"
}
# On a busy local daemon even container creation and copying can exceed 30s.
dkr() { dkr_for 180s "$@"; }
network= mysql_id= go_id= migrate_id= probe_id= passed=0
run_label=org.zerohome.staging.run
cleanup() {
    local rc=$? id suffix owned
    trap - EXIT
    set +e
    for suffix in probe go migrate mysql; do
        case "$suffix" in
            probe) id=$probe_id ;; go) id=$go_id ;; migrate) id=$migrate_id ;; mysql) id=$mysql_id ;;
        esac
        # A timed-out create may still have reached the daemon. Only clean up
        # an exact name bearing this run's unique ownership label.
        if [[ -z "$id" ]]; then
            owned=$(dkr ps -aq --filter "name=^/${name}-${suffix}$" --filter "label=${run_label}=${name}") || rc=1
            [[ "$owned" =~ ^[0-9a-f]{12,64}$ ]] && id=$owned
        fi
        if [[ -n "$id" ]]; then dkr rm -fv "$id" >/dev/null || rc=1; fi
    done
    if [[ -n "$network" ]]; then dkr network rm "$network" >/dev/null || rc=1; fi
    rm -rf -- "$work" || rc=1
    if (( rc == 0 && passed == 1 )); then
        printf '%s\n' 'PASS: isolated Go/MySQL/auth/ICE-config smoke only. Full Go staging remains BLOCKED.'
    elif (( rc != 0 )); then
        printf 'Staging run failed (run prefix: %s).\n' "$name" >&2
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

engine=$(dkr version --format '{{.Server.Version}}') || die 'Local Docker daemon is unavailable'
[[ "$engine" =~ ^([0-9]+)\. && ${BASH_REMATCH[1]} -ge 28 ]] || die 'Docker Engine 28+ is required for isolated bridge mode'
image_id() {
    dkr image inspect --format '{{.Id}}' "$1" || die "Required local image missing: $1 (no pulls)"
}
mysql_image=$(image_id mysql:8.4.8)
alpine_image=$(image_id alpine:3.23.3)
migration_image=$(image_id ghcr.io/zerolink-m/zerohome:stable)
actual=$(dkr image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$migration_image")
[[ "$actual" == "$revision" ]] || die "Migration image must have revision $revision"
arch=$(dkr image inspect --format '{{.Architecture}}' "$alpine_image")
case "$arch" in amd64|arm64) ;; *) die "Unsupported Alpine image architecture: $arch" ;; esac

printf 'Building current cmd/zerohome for linux/%s using cached modules only.\n' "$arch"
(
    cd -- "$repo"
    export GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off' GOEXPERIMENT=''
    [[ $(go env GOVERSION) == go1.26.8 ]] || die 'Go 1.26.8 is required'
    CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -mod=readonly -trimpath -buildvcs=false -o "$work/zerohome" ./cmd/zerohome
) || die 'Offline Go build failed; check the toolchain and local module cache'

# Isolated gateway mode keeps the host bridge unnumbered. Do not fall back
# to normal bridge mode on hosts without this option.
network=$(dkr network create --driver bridge --internal --ipv6=false \
    --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "$name")
mode=$(dkr network inspect --format '{{.Internal}} {{index .Options "com.docker.network.bridge.gateway_mode_ipv4"}}' "$network")
[[ "$mode" == 'true isolated' ]] || die 'Docker did not configure an internal isolated bridge'
mysql_id=$(dkr create --pull=never --label "${run_label}=${name}" --name "$name-mysql" --network "$network" --network-alias mysql \
    --no-healthcheck --tmpfs /var/lib/mysql:rw,size=768m \
    -e MYSQL_ROOT_PASSWORD=staging-only-root -e MYSQL_INITDB_SKIP_TZINFO=1 \
    -e MYSQL_DATABASE=staging_go -e MYSQL_USER=staging_go -e MYSQL_PASSWORD=staging-only-mysql "$mysql_image")
dkr start "$mysql_id" >/dev/null
mysql() {
    dkr exec -i -e MYSQL_PWD=staging-only-root "$mysql_id" mysql -uroot --batch --skip-column-names "$@"
}
# TCP readiness excludes the temporary socket-only initialization server.
deadline=$((SECONDS + 300))
until mysql --host=127.0.0.1 --connect-timeout=2 --execute='SELECT 1' </dev/null >/dev/null 2>&1; do
    [[ $(dkr inspect --format '{{.State.Running}}' "$mysql_id") == true ]] || die 'Disposable MySQL exited at startup'
    (( SECONDS < deadline )) || die 'Disposable MySQL TCP readiness timed out'
    sleep 1
done
[[ $(mysql --execute='SELECT VERSION()' </dev/null) == 8.4.8 ]] || die 'Expected MySQL 8.4.8'

# Python is only a schema tool and an HTTP test client, never an application server.
printf 'Applying migrations to the disposable schema (%s).\n' "$revision"
migrate_id=$(dkr create --pull=never --label "${run_label}=${name}" --name "$name-migrate" --network "$network" --no-healthcheck \
    -e DB_HOST=mysql -e DB_NAME=staging_go -e DB_USER=staging_go -e DB_PASSWORD=staging-only-mysql \
    "$migration_image" alembic upgrade head)
# The migration container has only synthetic credentials; keep its diagnostics
# visible so a startup error can be distinguished from an engine timeout.
dkr_for 600s start -a "$migrate_id" || die 'Disposable migration failed or timed out'
[[ $(dkr inspect --format '{{.State.ExitCode}}' "$migrate_id") == 0 ]] || die 'Disposable migration exited nonzero'
[[ $(mysql staging_go --execute="SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM alembic_version" </dev/null) == "$schema" ]] \
    || die "Expected exactly one Alembic revision: $schema"

mysql staging_go <<'SQL'
INSERT INTO global_settings (`key`, value) VALUES
    ('JWT_ALGORITHM', JSON_QUOTE('HS256')),
    ('JWT_SECRET_SESSION', JSON_QUOTE('staging-only-legacy-HS256-signing-key')),
    ('WEBRTC_STUN_SERVER', JSON_QUOTE('stun:turn:3478')),
    ('WEBRTC_TURN_SERVER', JSON_QUOTE('turn:turn:3478')),
    ('WEBRTC_TURNS_SERVER', JSON_QUOTE('')),
    ('WEBRTC_TURN_SECRET', JSON_QUOTE('staging-only-turn-key')),
    ('WEBRTC_TURN_CREDENTIAL_TTL_SECONDS', CAST('60' AS JSON))
ON DUPLICATE KEY UPDATE value=VALUES(value);
SQL

go_id=$(dkr create --pull=never --label "${run_label}=${name}" --name "$name-go" --network "$network" --network-alias go-api \
    --no-healthcheck --init --stop-timeout 20 --user 10001:10001 --cap-drop ALL \
    -e HOST=0.0.0.0 -e PORT=8000 -e ZEROHOME_APP_VERSION=staging-smoke \
    -e ZEROHOME_TRUST_PROXY_REAL_IP=0 -e ZEROHOME_ENABLE_ICE_CONFIG=1 \
    -e 'ZEROHOME_MYSQL_DSN=staging_go:staging-only-mysql@tcp(mysql:3306)/staging_go' \
    --entrypoint /zerohome "$alpine_image")
dkr cp "$work/zerohome" "$go_id:/zerohome"
dkr start "$go_id" >/dev/null

probe_id=$(dkr create --pull=never --label "${run_label}=${name}" --name "$name-probe" --network "$network" --no-healthcheck \
    --entrypoint python "$migration_image" -I /tmp/staging-probe.py)
dkr cp "$here/probe.py" "$probe_id:/tmp/staging-probe.py"
dkr_for 75s start -a "$probe_id" || die 'Go HTTP probe failed or timed out'
[[ $(dkr inspect --format '{{.State.ExitCode}}' "$probe_id") == 0 ]] || die 'Go HTTP probe exited nonzero'
dkr stop --time 20 "$go_id" >/dev/null
[[ $(dkr inspect --format '{{.State.ExitCode}}' "$go_id") == 0 ]] || die 'Go did not exit cleanly on SIGTERM'
passed=1
