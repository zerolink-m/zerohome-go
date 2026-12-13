#!/usr/bin/env bash
set -euo pipefail

usage() {
    printf 'Usage: %s [--help]\n' "${0##*/}"
    printf '%s\n' 'Run the disposable MySQL backup/restore launch prerequisite on the local Docker daemon.' \
        'No database, dump, credentials, volume or Docker context can be supplied.'
}
if [[ $# == 1 && ( $1 == --help || $1 == -h ) ]]; then usage; exit 0; fi
if (( $# != 0 )); then usage >&2; exit 2; fi

die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
schema=49100_device_activity
mysql_version=8.4.8
umask 077
work=$(mktemp -d /tmp/zerohome-restore.XXXXXXXX)
run=${work##*/}
mkdir -- "$work/docker"
label="org.zerohome.staging.restore=$run"
network=
phase=preflight
passed=0
containers=(verify restore-api restore-db seed donor-api migrate donor-db)

dkr() {
    local rc=0
    env -i PATH="$PATH" timeout --kill-after=30s 600s docker \
        --config "$work/docker" --host unix:///var/run/docker.sock "$@" || rc=$?
    if [[ $rc == 124 || $rc == 137 ]]; then
        printf 'Docker command %s exceeded its 600s budget or was killed (exit %s).\n' "$1" "$rc" >&2
    fi
    return "$rc"
}

cleanup() {
    local rc=$? owned suffix
    trap - EXIT
    trap '' HUP INT TERM
    set +e
    if [[ $rc != 0 ]]; then printf 'FAIL during %s (exit %s).\n' "$phase" "$rc" >&2; fi
    # Look up by exact name AND ownership label, including when a create timed out.
    if [[ $phase != preflight ]]; then
        for suffix in "${containers[@]}"; do
            if ! owned=$(dkr ps -aq --filter "name=^/${run}-${suffix}$" --filter "label=$label"); then
                rc=1
            elif [[ $owned =~ ^[0-9a-f]{12,64}$ ]]; then
                dkr inspect --format '{{json .State}}' "$owned" >"$work/$suffix.state" || rc=1
                dkr logs "$owned" >"$work/$suffix.container.log" 2>&1 || rc=1
                dkr rm -fv "$owned" >>"$work/cleanup.log" || rc=1
            elif [[ -n $owned ]]; then
                printf 'Unexpected container lookup for %s-%s\n' "$run" "$suffix" >&2
                rc=1
            fi
        done
        if ! owned=$(dkr network ls -q --filter "name=^${run}$" --filter "label=$label"); then
            rc=1
        elif [[ $owned =~ ^[0-9a-f]{12,64}$ ]]; then
            dkr network rm "$owned" >>"$work/cleanup.log" || rc=1
        elif [[ -n $owned ]]; then
            rc=1
        fi
    fi
    rm -f -- "$work/zerohome" "$work/probe.py" "$work/session.json" || rc=1
    if (( rc == 0 && passed == 1 )); then
        printf 'PASS: disposable MySQL backup/restore and restored Go HTTP checks\n'
    else
        printf 'Restore prerequisite NOT satisfied. Run: %s\n' "$run" >&2
        rc=1
    fi
    printf 'Private evidence: %s\n' "$work"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
exec > >(tee -a "$work/run.log") 2>&1
printf 'Restore smoke evidence directory: %s\n' "$work"

for tool in docker go timeout sha256sum cmp; do command -v "$tool" >/dev/null || die "Missing tool: $tool"; done
[[ -S /var/run/docker.sock ]] || die 'A local Docker socket is required at /var/run/docker.sock'
engine=$(dkr version --format '{{.Server.Version}}') || die 'Local Docker daemon is unavailable'
[[ $engine =~ ^([0-9]+)\. && ${BASH_REMATCH[1]} -ge 28 ]] || die 'Docker Engine 28+ is required for isolated bridge mode'
image_id() {
    local id
    id=$(dkr image inspect --format '{{.Id}}' "$1") || die "Required local image unavailable: $1 (no pulls)"
    [[ $id =~ ^sha256:[0-9a-f]{64}$ ]] || die "Invalid image ID for $1"
    printf '%s\n' "$id"
}
mysql_image=$(image_id "mysql:$mysql_version")
alpine_image=$(image_id alpine:3.23.3)
migration_image=$(image_id ghcr.io/zerolink-m/zerohome:stable)
actual=$(dkr image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$migration_image")
[[ $actual == "$revision" ]] || die "Migration image must have OCI revision $revision"
arch=$(dkr image inspect --format '{{.Architecture}}' "$alpine_image")
case "$arch" in amd64|arm64) ;; *) die "Unsupported Alpine architecture: $arch" ;; esac
printf 'Docker=%s MySQL image=%s Go runtime image=%s\nMigration image=%s revision=%s\n' \
    "$engine" "$mysql_image" "$alpine_image" "$migration_image" "$revision" | tee "$work/provenance.txt"

(
    cd -- "$repo"
    export GOENV=off GOWORK=off GOFLAGS='' GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOVCS='*:off' GOEXPERIMENT=''
    export CGO_ENABLED=0 GOOS=linux GOARCH="$arch"
    [[ $(go env GOVERSION) == go1.26.8 ]] || die 'Go 1.26.8 is required'
    timeout --kill-after=30s 600s go build -mod=readonly -trimpath -buildvcs=false -o "$work/zerohome" ./cmd/zerohome
) || die 'Offline build of current Go checkout failed; check the toolchain and local module cache'
chmod 0755 "$work/zerohome"
sha256sum "$work/zerohome" >>"$work/provenance.txt"

phase=network
network=$(dkr network create --label "$label" --driver bridge --internal --ipv6=false \
    --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "$run")
[[ $(dkr network inspect --format '{{.Internal}} {{index .Options "com.docker.network.bridge.gateway_mode_ipv4"}}' "$network") == 'true isolated' ]] \
    || die 'Docker did not configure an internal isolated bridge'

db() {
    local side=$1
    shift
    dkr exec -i -e MYSQL_PWD=restore-only-root "$run-$side-db" \
        mysql --no-defaults --no-login-paths --batch --skip-column-names --binary-mode --local-infile=0 -uroot "$@"
}
start_mysql() {
    local side=$1 deadline
    dkr create --pull=never --label "$label" --name "$run-$side-db" --network "$network" --network-alias "$side-db" \
        --no-healthcheck --tmpfs /var/lib/mysql:rw,size=768m \
        -e MYSQL_ROOT_PASSWORD=restore-only-root -e MYSQL_INITDB_SKIP_TZINFO=1 \
        -e "MYSQL_DATABASE=smoke_$side" -e MYSQL_USER=smoke_app -e MYSQL_PASSWORD=restore-only-app \
        "$mysql_image" --skip-log-bin >/dev/null
    dkr start "$run-$side-db" >/dev/null
    # TCP excludes the temporary socket-only initialization server.
    deadline=$((SECONDS + 600))
    until db "$side" --protocol=TCP --host=127.0.0.1 --execute='SELECT 1' </dev/null >"$work/$side-readiness.log" 2>&1; do
        [[ $(dkr inspect --format '{{.State.Running}}' "$run-$side-db") == true ]] || die "$side MySQL exited at startup"
        (( SECONDS < deadline )) || die "$side MySQL TCP readiness timed out"
        sleep 2
    done
    [[ $(db "$side" --execute='SELECT VERSION()' </dev/null) == "$mysql_version" ]] || die "Unexpected $side MySQL version"
    [[ $(db "$side" --execute="SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='smoke_$side'" </dev/null) == 0 ]] \
        || die "Expected an empty smoke_$side schema"
}
check_head() {
    local side=$1
    [[ $(db "$side" "smoke_$side" --execute="SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM alembic_version" </dev/null) == "$schema" ]] \
        || die "$side must have exactly one Alembic revision: $schema"
    printf '%s: MySQL %s, Alembic %s\n' "$side" "$mysql_version" "$schema" | tee -a "$work/provenance.txt"
}
start_go() {
    local side=$1
    dkr create --pull=never --label "$label" --name "$run-$side-api" --network "$network" --network-alias "$side-api" \
        --no-healthcheck --init --user 10001:10001 --cap-drop ALL \
        -e HOST=0.0.0.0 -e PORT=8000 -e "ZEROHOME_APP_VERSION=$side-restore-smoke" \
        -e "ZEROHOME_MYSQL_DSN=smoke_app:restore-only-app@tcp($side-db:3306)/smoke_$side" \
        --entrypoint /zerohome "$alpine_image" >/dev/null
    dkr cp "$work/zerohome" "$run-$side-api:/zerohome"
    dkr start "$run-$side-api" >/dev/null
}
run_probe() {
    local name=$1
    dkr create --pull=never --label "$label" --name "$run-$name" --network "$network" --no-healthcheck \
        --entrypoint python "$migration_image" -I /tmp/probe.py "$name" >/dev/null
    dkr cp "$work/probe.py" "$run-$name:/tmp/probe.py"
    if [[ $name == verify ]]; then dkr cp "$work/session.json" "$run-$name:/tmp/session.json"; fi
    dkr start -a "$run-$name" || die "HTTP probe ($name) failed"
    [[ $(dkr inspect --format '{{.State.ExitCode}}' "$run-$name") == 0 ]] || die "HTTP probe ($name) exited nonzero"
    if [[ $name == seed ]]; then
        dkr cp "$run-$name:/tmp/session.json" "$work/session.json"
        # docker cp gives uploads to root; the image's Python user must be
        # able to read this fixture. The host evidence directory stays 0700.
        chmod 0644 "$work/session.json"
    fi
}

# Python is only an HTTP client and migration tool, never the API server.
cat >"$work/probe.py" <<'PY'
import http.client
import json
from pathlib import Path
import sys
import time

mode, = sys.argv[1:]
side = {"seed": "donor", "verify": "restore"}[mode]
state = Path("/tmp/session.json")
credentials = {"email": "restore-smoke@example.test", "password": "restore-only-fixture-password"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def request(method, path, status, code, payload=None, token=None):
    conn = http.client.HTTPConnection(f"{side}-api", 8000, timeout=600)
    headers = {"User-Agent": "zerohome-restore-smoke/1", "Accept": "application/json"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    try:
        conn.request(method, path, json.dumps({"data": payload}) if payload is not None else None, headers)
        response = conn.getresponse()
        require(response.status == status, f"{method} {path}: HTTP {response.status}, wanted {status}")
        envelope = json.loads(response.read(256 * 1024))
        require(envelope.get("code") == code, f"{method} {path}: expected API code {code}")
        return envelope["data"]
    finally:
        conn.close()


def sessions(uid, token, count):
    path = f"/v1/users/{uid}/sessions"
    result = request("GET", path, 200, "000", token=token)["sessions"]
    require(isinstance(result, list) and len(result) == count, f"expected {count} persisted session(s)")
    ids = {session["id"] for session in result}
    require(len(ids) == count, "expected distinct session IDs")
    return ids


def main():
    deadline = time.monotonic() + 600
    while True:
        try:
            health = request("GET", "/v1/health", 200, "000")
            break
        except OSError:
            require(time.monotonic() < deadline, "Go health readiness timed out")
            time.sleep(2)
    require(health["status"] == "ok", "Go health payload mismatch")
    version = request("GET", "/v1/version", 200, "000")
    require(version["version"]["app"] == f"{side}-restore-smoke", "wrong Go instance")

    if mode == "seed":
        user = {**credentials, "name": "Restore", "surname": "Smoke"}
        result = request("POST", "/v1/auth/register", 201, "039", {"user": user})
        uid, token = result["user"]["id"], result["token"]
        require(type(uid) is int and uid > 0 and isinstance(token, str) and token, "invalid registration")
        sid, = sessions(uid, token, 1)
        state.write_text(json.dumps({"uid": uid, "token": token, "sid": sid}), encoding="utf-8")
        print("Donor: registered synthetic user and verified one persisted session")
    else:
        before = json.loads(state.read_text(encoding="utf-8"))
        uid, token, sid = before["uid"], before["token"], before["sid"]
        require(sessions(uid, token, 1) == {sid}, "old bearer did not return the original session ID")
        login = request("POST", "/v1/auth/login", 200, "014", {"credentials": credentials})
        fresh = login["token"]
        require(isinstance(fresh, str) and fresh and fresh != token, "login did not issue a new bearer")
        require(sid in sessions(uid, fresh, 2), "original session missing after login")
        print("Restore: original bearer and session ID survived; restored password login persisted a second session")


try:
    main()
except ValueError as exc:
    # JSON parsing errors can quote input, so report only our explicit checks.
    sys.exit(f"FAIL: {exc}" if type(exc) is ValueError else f"FAIL: {type(exc).__name__}")
except Exception as exc:
    sys.exit(f"FAIL: {type(exc).__name__} (response and credentials withheld)")
PY
chmod 0644 "$work/probe.py" # docker cp gives uploads to root; Python runs unprivileged.

phase=donor-start
printf '%s\n' 'Starting fresh donor MySQL.'
start_mysql donor
phase=migration
dkr create --pull=never --label "$label" --name "$run-migrate" --network "$network" --no-healthcheck \
    -e DB_HOST=donor-db -e DB_NAME=smoke_donor -e DB_USER=smoke_app -e DB_PASSWORD=restore-only-app \
    "$migration_image" alembic upgrade head >/dev/null
dkr start -a "$run-migrate" || die 'Pinned Alembic upgrade failed'
[[ $(dkr inspect --format '{{.State.ExitCode}}' "$run-migrate") == 0 ]] || die 'Alembic exited nonzero'
check_head donor
phase=donor-fixture
start_go donor
run_probe seed
stop_clean() {
    dkr stop --time 600 "$run-$1" >/dev/null
    [[ $(dkr inspect --format '{{.State.ExitCode}}' "$run-$1") == 0 ]] || die "$1 did not stop cleanly"
}
stop_clean donor-api

backup() {
    local side=$1
    dkr exec -e MYSQL_PWD=restore-only-root "$run-$side-db" mysqldump --no-defaults \
        --no-login-paths -uroot --single-transaction --skip-lock-tables --no-tablespaces \
        --set-gtid-purged=OFF --skip-comments --order-by-primary --hex-blob \
        --routines --events --triggers "smoke_$side"
}
phase=backup
printf '%s\n' 'Capturing full schema and data from the quiesced donor.'
backup donor >"$work/backup.sql.partial"
[[ -s $work/backup.sql.partial ]] || die 'Backup was empty'
mv -- "$work/backup.sql.partial" "$work/backup.sql"
(cd -- "$work" && sha256sum backup.sql >backup.sha256)
stop_clean donor-db

phase=restore-start
printf '%s\n' 'Starting separate, empty restore MySQL.'
start_mysql restore
phase=import
(cd -- "$work" && sha256sum --check backup.sha256)
# The restore user can modify only its own schema. No Alembic, DDL or fixture
# seeding is run against the destination apart from the contents of the dump.
dkr exec -i -e MYSQL_PWD=restore-only-app "$run-restore-db" \
    mysql --no-defaults --no-login-paths --protocol=TCP --host=127.0.0.1 --binary-mode --local-infile=0 \
    -usmoke_app smoke_restore <"$work/backup.sql"
check_head restore
phase=compare
backup restore >"$work/restored.sql"
cmp -- "$work/backup.sql" "$work/restored.sql" || die 'Restored schema/data dump differs from donor backup'
printf '%s\n' 'Restore: schema and data dump match byte for byte before HTTP writes.'
phase=restored-http
start_go restore
run_probe verify
stop_clean restore-api
stop_clean restore-db
passed=1
