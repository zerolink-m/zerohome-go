#!/usr/bin/env bash
# Run only against fresh Docker resources. No external URL, DSN, or env file is accepted.
set -euo pipefail
export_schema=false
runtime_fixture=false
preferences_fixture=false
sharing_fixture=false
recordings_fixture=false
compare_args=()
for arg in "$@"; do
    case "$arg" in
        --discovery) compare_args+=(--discovery) ;;
        --users|--config-write) runtime_fixture=true; compare_args+=("$arg") ;;
        --preferences) preferences_fixture=true; compare_args+=("$arg") ;;
        --sharing) sharing_fixture=true; compare_args+=("$arg") ;;
        --recordings) recordings_fixture=true; compare_args+=("$arg") ;;
        --python-schema) export_schema=true ;;
        *) printf 'Usage: %s [--discovery] [--users] [--config-write] [--preferences] [--sharing] [--recordings] [--python-schema]\n' "$0" >&2; exit 2 ;;
    esac
done
if "$export_schema"; then compare_args+=(--python-schema-output /tmp/session-schema.json); fi
if "$recordings_fixture" && ! command -v ffmpeg >/dev/null; then
    printf '%s\n' '--recordings requires ffmpeg' >&2
    exit 1
fi
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -- "$here/../.." && pwd)
revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
python_image=$(docker image inspect --format '{{.Id}}' ghcr.io/zerolink-m/zerohome:stable)
mysql_image=$(docker image inspect --format '{{.Id}}' mysql:8.4.8)
actual=$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$python_image")
if [[ "$actual" != "$revision" ]]; then
    printf 'Wrong Python image revision: expected %s, found %s\n' "$revision" "$actual" >&2
    exit 1
fi
arch=$(docker image inspect --format '{{.Architecture}}' "$python_image")
work=$(mktemp -d "${TMPDIR:-/tmp}/zerohome-session.XXXXXXXX")
name=${work##*/}
network= mysql_id= migrate_id= python_id= go_id=
cleanup() {
    local status=$? id
    trap - EXIT
    set +e
    if (( status != 0 )); then
        if "$sharing_fixture" || "$recordings_fixture"; then
            printf 'Container log tails withheld for --sharing/--recordings to avoid exposing tokens.\n' >&2
        else
            for id in "$mysql_id" "$python_id" "$go_id"; do
                [[ -z "$id" ]] || docker logs --tail 35 "$id" >&2
            done
        fi
    fi
    for id in "$migrate_id" "$python_id" "$go_id" "$mysql_id"; do
        if [[ -n "$id" ]]; then docker rm -fv "$id" >/dev/null || status=1; fi
    done
    if [[ -n "$network" ]]; then docker network rm "$network" >/dev/null || status=1; fi
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'Python revision: %s\nGo: building Linux/%s session server\n' "$revision" "$arch"
(cd -- "$repo"; CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -o "$work/zerohome" ./cmd/zerohome)
python_recording_args=() go_recording_args=()
if "$recordings_fixture"; then
    # Generate tiny playable files (no inputs from a device or host media library).
    mkdir -p -- "$work/recordings/721" "$work/recordings/722"
    for spec in 721:red:1700000000 722:blue:1700000002; do
        IFS=: read -r camera color timestamp <<< "$spec"
        dir="$work/recordings/$camera"
        ffmpeg -nostdin -hide_banner -loglevel error -f lavfi -i "color=c=$color:s=32x32:r=4" \
            -t 1 -c:v mpeg4 -threads 1 -movflags +faststart "$dir/clip.mp4"
        touch -m -d "@$timestamp" "$dir/clip.mp4"
        chmod 755 "$dir"
        chmod 644 "$dir/clip.mp4"
    done
    cp -- "$work/recordings/721/clip.mp4" "$work/recordings/721/second.mp4"
    touch -m -d '@1700000001' "$work/recordings/721/second.mp4"
    chmod 755 "$work/recordings"
    chmod 644 "$work/recordings/721/second.mp4"
    python_recording_args=(--mount "type=bind,src=$work/recordings,dst=/parity-recordings,readonly")
    go_recording_args=("${python_recording_args[@]}" --env ZEROHOME_RECORDING_ROOT=/parity-recordings)
fi
network=$(docker network create --internal "$name")
mysql_id=$(docker create --name "$name-mysql" --network "$network" --network-alias mysql \
    --env MYSQL_ROOT_PASSWORD=parity-root --env MYSQL_INITDB_SKIP_TZINFO=1 \
    --tmpfs /var/lib/mysql:rw,size=512m "$mysql_image")
docker start "$mysql_id" >/dev/null
mysql() {
    docker exec -i --env MYSQL_PWD=parity-root "$mysql_id" \
        mysql --user=root --batch --skip-column-names "$@"
}
wait_until() {
    local description=$1 container=$2 deadline=$((SECONDS + 600))
    shift 2
    while (( SECONDS < deadline )); do
        if "$@" >/dev/null 2>&1; then return; fi
        if [[ $(docker inspect --format '{{.State.Running}}' "$container") != true ]]; then
            printf '%s container exited before becoming ready\n' "$description" >&2
            return 1
        fi
        sleep 2
    done
    printf 'Timed out waiting for %s\n' "$description" >&2
    return 1
}
# TCP is not enabled on the temporary server used to initialize the MySQL data directory.
wait_until 'MySQL TCP readiness' "$mysql_id" mysql --host=127.0.0.1 --connect-timeout=2 --execute='SELECT 1'
version=$(mysql --execute='SELECT VERSION()')
[[ "$version" == 8.4.8 ]] || { printf 'Expected MySQL 8.4.8, got %s\n' "$version" >&2; exit 1; }
printf 'MySQL %s is ready\n' "$version"
mysql <<'SQL'
CREATE DATABASE parity_python CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE DATABASE parity_go CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE USER 'parity_python'@'%' IDENTIFIED BY 'parity-python';
CREATE USER 'parity_go'@'%' IDENTIFIED BY 'parity-go';
GRANT ALL ON parity_python.* TO 'parity_python'@'%';
GRANT ALL ON parity_go.* TO 'parity_go'@'%';
SQL
for target in python go; do
    migrate_id=$(docker create --name "$name-migrate-$target" --network "$network" --no-healthcheck \
        --env DB_HOST=mysql --env "DB_NAME=parity_$target" \
        --env "DB_USER=parity_$target" --env "DB_PASSWORD=parity-$target" \
        "$python_image" alembic upgrade head)
    docker start -a "$migrate_id"
    [[ $(docker inspect --format '{{.State.ExitCode}}' "$migrate_id") == 0 ]]
    head=$(mysql "parity_$target" --execute='SELECT version_num FROM alembic_version')
    printf '%s Alembic head: %s\n' "$target" "$head"
    [[ "$head" == 49100_device_activity ]] || exit 1
    docker rm -v "$migrate_id" >/dev/null
    migrate_id=
done

# This fixed signing key is exclusively for the disposable legacy JWT fixtures.
legacy_secret=parity-only-legacy-HS256-signing-key
for target in python go; do
    mysql "parity_$target" <<SQL
INSERT INTO global_settings (\`key\`, value) VALUES
    ('JWT_SECRET_SESSION', JSON_QUOTE('$legacy_secret')),
    ('JWT_ALGORITHM', JSON_QUOTE('HS256'))
ON DUPLICATE KEY UPDATE value=VALUES(value);
SQL
done

if "$sharing_fixture" || "$recordings_fixture"; then
    # Use a separate, disposable HS256 key for share JWTs. Both apps read it at startup.
    for target in python go; do
        mysql "parity_$target" <<'SQL'
INSERT INTO global_settings (`key`, value) VALUES
    ('JWT_SECRET_SHARE', JSON_QUOTE('parity-only-HS256-share-signing-key'))
ON DUPLICATE KEY UPDATE value=VALUES(value);
SQL
    done
fi

# Disable unrelated workers before normal Python application startup. In particular,
# the periodic expiry sweep must not race the explicit HTTP expiry checks.
mysql parity_python <<'SQL'
INSERT INTO global_settings (`key`, value) VALUES
    ('SESSION_CLEANUP_ENABLED', CAST('false' AS JSON)),
    ('HEALTHCHECK_ENABLED', CAST('false' AS JSON)),
    ('SWITCH_SYNC_ENABLED', CAST('false' AS JSON)),
    ('CONNECTION_SYNC_ENABLED', CAST('false' AS JSON)),
    ('TUYA_EVENTS_ENABLED', CAST('false' AS JSON)),
    ('MOTION_DETECTION_ENABLED', CAST('false' AS JSON)),
    ('MOTION_CLEANUP_ENABLED', CAST('false' AS JSON)),
    ('STARTUP_WARMUP_ENABLED', CAST('false' AS JSON)),
    ('NOTIFY_ENABLED', CAST('false' AS JSON))
ON DUPLICATE KEY UPDATE value=CAST('false' AS JSON);
SQL
python_id=$(docker create --name "$name-python" --network "$network" --no-healthcheck \
    --env DB_HOST=mysql --env DB_NAME=parity_python --env DB_USER=parity_python \
    --env DB_PASSWORD=parity-python --env HOST=0.0.0.0 --env PORT=8000 \
    --mount "type=bind,src=$here/compare.py,dst=/parity-compare.py,readonly" \
    "${python_recording_args[@]}" "$python_image")
go_id=$(docker create --name "$name-go" --network "$network" --network-alias go-api --no-healthcheck \
    --env HOST=0.0.0.0 --env PORT=8000 --env ZEROHOME_TRUST_PROXY_REAL_IP=1 \
    --env 'ZEROHOME_MYSQL_DSN=parity_go:parity-go@tcp(mysql:3306)/parity_go?timeout=5s&readTimeout=5s&writeTimeout=5s' \
    --mount "type=bind,src=$work/zerohome,dst=/parity-go,readonly" \
    "${go_recording_args[@]}" --entrypoint /parity-go "$python_image")
docker start "$python_id" "$go_id" >/dev/null
ready_http() {
    docker exec "$python_id" python -I -c \
        'import sys, http.client; c=http.client.HTTPConnection(sys.argv[1], 8000, timeout=2); c.request("GET", "/v1/health"); sys.exit(c.getresponse().status != 200)' "$1"
}
wait_until 'Python HTTP readiness' "$python_id" ready_http 127.0.0.1
wait_until 'Go HTTP readiness' "$go_id" ready_http go-api

# Seed after both apps are ready so normal deferred activity writes do not
# introduce timing-dependent timestamp differences on ordinary list reads.
python3 -I "$here/fixture.py" "$work" "$legacy_secret"
for target in python go; do
    mysql "parity_$target" < "$work/fixture.sql"
done
if "$preferences_fixture"; then
    for target in python go; do
        mysql "parity_$target" <<'SQL'
START TRANSACTION;
INSERT INTO cams (id, owner, name, enabled, protocol, address, port, username, password, updated_at, added_at) VALUES
    (701, 10, 'Parity shared camera', 1, 'rtsp', '192.0.2.91', 554, '', '', 1700000000, 1700000000),
    (702, 10, 'Parity private camera', 0, 'rtsp', '192.0.2.92', 554, '', '', 1700000000, 1700000000);
INSERT INTO invitations (device_type, device_id, email, recipient_id, invited_by, status, invited_at, responded_at)
VALUES ('cams', 701, 'other@example.com', 20, 10, 'accepted', 1700000000, 1700000001);
COMMIT;
SQL
    done
fi
if "$sharing_fixture"; then
    # Do not reuse the preference suite's cameras or its pre-accepted invitation.
    for target in python go; do
        mysql "parity_$target" <<'SQL'
START TRANSACTION;
INSERT INTO cams (id, owner, name, enabled, protocol, address, port, username, password, updated_at, added_at) VALUES
    (711, 10, 'Parity invitation camera', 1, 'rtsp', '192.0.2.93', 554, '', '', 1700000000, 1700000000),
    (712, 10, 'Parity stream camera', 1, 'rtsp', '192.0.2.94', 554, '', '', 1700000000, 1700000000);
INSERT INTO switches (id, owner, name, enabled, state_updated_at, added_at, updated_at) VALUES
    (713, 10, 'Parity synthetic switch', 1, 1700000000, 1700000000, 1700000000);
COMMIT;
SQL
    done
fi
if "$recordings_fixture"; then
    for target in python go; do
        mysql "parity_$target" <<'SQL'
INSERT INTO cams (id, owner, name, enabled, protocol, address, port, username, password,
                  updated_at, added_at, `record`, record_type, record_metadata) VALUES
    (721, 10, 'Parity recording camera', 1, 'rtsp', '192.0.2.95', 554, '', '', 1700000000, 1700000000,
     1, 'local', JSON_OBJECT('local', JSON_OBJECT('path', '/parity-recordings/721'))),
    (722, 20, 'Parity other recording camera', 1, 'rtsp', '192.0.2.96', 554, '', '', 1700000000, 1700000000,
     1, 'local', JSON_OBJECT('local', JSON_OBJECT('path', '/parity-recordings/722')));
SQL
    done
fi
if "$runtime_fixture"; then
    for target in python go; do
        mysql "parity_$target" <<'SQL'
START TRANSACTION;
INSERT INTO system_settings (id, revision, updated_at) VALUES (1, 7, 1700000000)
ON DUPLICATE KEY UPDATE revision=7, updated_at=1700000000;
INSERT INTO nodes (node_id, address, started_at, heartbeat_at, version, capabilities, configuration)
VALUES ('parity-node-a', '192.0.2.80', 1700000000, 1700000001, 'parity-1', JSON_OBJECT(), JSON_OBJECT());
INSERT INTO node_settings (node_id, `key`, value) VALUES
    ('parity-node-a', 'NODE_ADDRESS', JSON_QUOTE('192.0.2.80')),
    ('parity-node-a', 'WEBRTC_UDP_PORT_MIN', CAST('50000' AS JSON));
INSERT INTO node_capabilities (node_id, capability, supported, enabled, capacity)
VALUES ('parity-node-a', 'hls', 1, 0, NULL);
INSERT INTO global_settings (`key`, value) VALUES
    ('SESSION_CLEANUP_ENABLED', CAST('false' AS JSON)),
    ('HLS_ENABLED', CAST('false' AS JSON)),
    ('MOTION_DETECTION_ENABLED', CAST('false' AS JSON)),
    ('MOTION_DEBUG_LOG', CAST('false' AS JSON)),
    ('MOTION_COOLDOWN_SECONDS', CAST('0' AS JSON)),
    ('NOTIFY_JOB_RETENTION_DAYS', CAST('7' AS JSON)),
    ('PARITY_UNRECOGNIZED_SETTING', JSON_QUOTE('parity-unknown-setting'))
ON DUPLICATE KEY UPDATE value=VALUES(value);
COMMIT;
SQL
    done
fi
status=0
docker exec -i "$python_id" python -I /parity-compare.py "${compare_args[@]}" < "$work/tokens.json" || status=$?
if "$export_schema"; then
    schema=$(mktemp "${TMPDIR:-/tmp}/zerohome-python-session-schema.XXXXXXXX.json")
    if docker exec "$python_id" python -I -c 'from pathlib import Path; print(Path("/tmp/session-schema.json").read_text(), end="")' > "$schema"; then
        printf 'Python protected schema data: %s\n' "$schema"
    else
        rm -f -- "$schema"
        status=1
    fi
fi
# Final state: only the still-valid list/legacy fixtures remain after lifecycle logout.
for target in python go; do
    remaining=$(mysql "parity_$target" --execute='SELECT id FROM sessions ORDER BY id')
    if [[ "$remaining" == $'101\n102\n103\n201\n301\n404' ]]; then
        printf 'PASS %s persisted session cleanup\n' "$target"
    else
        printf 'FAIL %s persisted session cleanup: remaining ids: %s\n' "$target" "${remaining//$'\n'/, }" >&2
        status=1
    fi
done
exit "$status"
