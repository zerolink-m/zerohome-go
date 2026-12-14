#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C

revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
mysql_version=8.4.8
head_revision=49100_device_activity
schema=staging_go
donor_socket=/var/run/mysqld/mysqld.sock
label=org.zerohome.staging.schema-export
# Final base tables from the pinned Alembic upgrade, including its version table.
tables=(alembic_version assignments camera_assignment_locks cams connection_credentials connection_resources
        connections favorites global_settings invitations motion_events node_capabilities node_settings nodes
        notification_jobs push_settings sessions sharings switches system_settings user_tile_layout users)

usage() {
    printf '%s\n' "Usage: ${0##*/} --disposable-docker-socket /absolute/path/docker.sock" \
        '       [--output-parent /absolute/private/directory]' \
        "       ${0##*/} --approve /absolute/path/zerohome-schema.RUN REVIEWED_SHA256" \
        'A fresh run directory is created under /tmp by default, or under an owned 0700 parent outside Git.' \
        'Use only a dedicated disposable non-production Docker host/daemon with trusted cached images.' \
        'Review every line of schema.sql.pending, including version comments, per docs/staging-socket-smoke.md.' \
        'Only approve with the recorded candidate digest after that review; never edit the candidate.'
}

die() {
    printf 'FAIL: %s\n' "$*" >&2
    if [[ -n ${work:-} ]]; then printf 'FAIL: %s\n' "$*" >>"$work/producer.log"; fi
    exit 1
}
log() { printf '%s\n' "$*" >>"$work/producer.log"; }
digest() {
    local sum
    sum=$(sha256sum <"$1") && printf '%s\n' "${sum%% *}"
}

work=
private_directory() {
    [[ -d $1 && ! -L $1 && -O $1 && $(stat -c '%a' -- "$1") == 700 ]]
}

check_parent() {
    local path=$1 owner mode canonical
    [[ $path == /* && $path != / && ! $path =~ [[:cntrl:]] && -d $path ]] &&
        IFS= read -r -d '' canonical < <(realpath -ze -- "$path") &&
        [[ $canonical == "$path" ]] || die 'Expected a canonical absolute parent without symlinks'
    [[ $path == /tmp ]] || private_directory "$path" || die 'Expected an owned mode 0700 output parent'
    # Protect subsequent path-based writes from replacement via an untrusted ancestor.
    while [[ -n $path ]]; do
        [[ ! -e $path/.git && ! -L $path/.git ]] || die 'Keep schema exports outside Git worktrees'
        read -r owner mode < <(stat -c '%u %a' -- "$path") || die 'Cannot inspect output parent'
        (( (owner == 0 || owner == EUID) && (!(8#$mode & 022) || (8#$mode & 01000)) )) ||
            die 'Unsafe output parent ownership or permissions'
        path=${path%/*}
    done
}

new_run() {
    local dir
    dir=$(mktemp -d -- "$1/zerohome-schema.XXXXXXXX") || die 'Cannot create fresh exporter run'
    private_directory "$dir" || die 'Cannot secure exporter run directory'
    printf '%s\n' "$dir"
}

check_run() {
    [[ ${1##*/} =~ ^zerohome-schema\.[A-Za-z0-9]{8}$ ]] || die 'Expected an exporter run name'
    check_parent "${1%/*}"
    private_directory "$1" || die 'Expected an owned, private exporter run directory'
}

approve() {
    local dir=$1 reviewed=$2 actual image
    local -a verified
    check_run "$dir"
    [[ $reviewed =~ ^[0-9a-f]{64}$ ]] || die 'Supply the recorded candidate SHA-256 after reviewing the complete SQL'
    local file
    for file in producer.log ready-for-review schema.sql.pending; do
        [[ -f $dir/$file && ! -L $dir/$file && -O $dir/$file ]] || die 'No complete candidate ready for review'
    done
    mapfile -t verified <"$dir/ready-for-review"
    [[ ${#verified[@]} == 2 && ${verified[0]} =~ ^sha256:[0-9a-f]{64}$ && ${verified[1]} == "$reviewed" ]] ||
        die 'Approval does not match the recorded candidate'
    image=${verified[0]}
    actual=$(digest "$dir/schema.sql.pending") || die 'Cannot hash reviewed candidate'
    [[ $actual == "$reviewed" ]] || die 'Candidate changed after export; do not approve'
    [[ ! -e $dir/schema.sql && ! -L $dir/schema.sql && ! -e $dir/schema.provenance && ! -L $dir/schema.provenance ]] ||
        die 'Refusing to overwrite export outputs'
    work=$dir
    log "operator_review=complete sha256=$reviewed utc=$(date -u +%FT%TZ)"
    # Hard link the byte-identical candidate without replacing any existing path.
    ln -T -- "$dir/schema.sql.pending" "$dir/schema.sql"
    ( set -o noclobber; printf '%s\n' 'format=zerohome-socket-smoke-v1' 'source=disposable-clean-alembic-upgrade' \
        "image_id=$image" "image_revision=$revision" "mysql_version=$mysql_version" "alembic_head=$head_revision" \
        "sha256=$reviewed" >"$dir/schema.provenance" )
    [[ $(digest "$dir/schema.sql") == "$reviewed" ]] || die 'Published SQL does not match reviewed digest'
    chmod 400 -- "$dir/schema.provenance"
    log 'result=verified schema-only export'
    rm -- "$dir/schema.sql.pending" "$dir/ready-for-review"
    printf '%s\n' "$dir/schema.sql" "$dir/schema.provenance" "$dir/producer.log"
}

# Offline destination tests source only the definitions above.
[[ ${BASH_SOURCE[0]} == "$0" ]] || return 0

parent=/tmp
case ${1:-} in
    -h|--help) usage; exit 0 ;;
    --approve) [[ $# == 3 ]] || { usage >&2; exit 2; }; approve "$2" "$3"; exit ;;
    --disposable-docker-socket)
        if [[ $# == 4 && $3 == --output-parent ]]; then
            parent=$4
            private_directory "$parent" || die 'Expected an existing owned mode 0700 output parent'
        elif [[ $# != 2 ]]; then usage >&2; exit 2; fi
        check_parent "$parent"
        [[ $2 == /* && -S $2 ]] || die 'Specify the absolute socket of a disposable Docker daemon' ;;
    *) usage >&2; exit 2 ;;
esac
for tool in docker timeout openssl python3 sha256sum; do command -v "$tool" >/dev/null || die "Missing tool: $tool"; done
engine_socket=$2
work=$(new_run "$parent")
run=${work##*/}
mkdir -m 700 -- "$work/docker"
log "run=$run started_utc=$(date -u +%FT%TZ)"
printf 'Private producer diagnostics: %s/producer.log\n' "$work" >&2

dkr() {
    local rc=0
    env -i PATH="$PATH" timeout --kill-after=10s 600s docker --config "$work/docker" \
        --host "unix://$engine_socket" "$@" || rc=$?
    if (( rc == 124 || rc == 137 )); then log "docker_subcommand=$1 timeout=600s rc=$rc"; fi
    return "$rc"
}

network_attempted=0 mysql_attempted=0 migration_attempted=0
network_id= mysql_id= migration_id= migration_image= candidate_digest=
cleanup() {
    local rc=$? owned attempt suffix id
    trap - EXIT
    set +e
    for suffix in migrate mysql; do
        if [[ $suffix == migrate ]]; then attempt=$migration_attempted; id=$migration_id
        else attempt=$mysql_attempted; id=$mysql_id; fi
        (( attempt )) || continue
        # A timed-out create might have reached the daemon: recover only exact owned names.
        if [[ ! $id =~ ^[0-9a-f]{64}$ ]]; then
            owned=$(dkr ps -aq --no-trunc --filter "name=^/${run}-${suffix}$" --filter "label=$label=$run" 2>>"$work/producer.log") || rc=1
            id=$owned
        fi
        if [[ $id =~ ^[0-9a-f]{64}$ ]]; then
            if (( rc != 0 )); then dkr logs "$id" >"$work/$suffix.container.log" 2>&1; fi
            dkr rm -fv "$id" >>"$work/producer.log" 2>&1 || rc=1
        elif [[ -n $id ]]; then rc=1
        fi
    done
    if (( network_attempted )); then
        if [[ ! $network_id =~ ^[0-9a-f]{64}$ ]]; then
            network_id=$(dkr network ls -q --no-trunc --filter "name=^${run}$" --filter "label=$label=$run" 2>>"$work/producer.log") || rc=1
        fi
        if [[ $network_id =~ ^[0-9a-f]{64}$ ]]; then
            dkr network rm "$network_id" >>"$work/producer.log" 2>&1 || rc=1
        elif [[ -n $network_id ]]; then rc=1
        fi
    fi
    if (( rc == 0 )) && [[ $candidate_digest =~ ^[0-9a-f]{64}$ ]]; then
        log 'cleanup=complete; awaiting full operator SQL review' &&
        printf '%s\n' "$migration_image" "$candidate_digest" >"$work/ready-for-review" &&
        printf 'Review %s/schema.sql.pending (including all executable comments), then run:\n  %q --approve %q %s\n' \
            "$work" "$0" "$work" "$candidate_digest" && exit 0
        rm -f -- "$work/ready-for-review"
    fi
    log "result=failed utc=$(date -u +%FT%TZ); no approved inputs"
    printf 'Export not approved; diagnostics retained in %s\n' "$work" >&2
    (( rc != 0 )) || rc=1
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

engine=$(dkr version --format '{{.Server.Version}}' 2>>"$work/producer.log") || die 'Disposable Docker daemon unavailable'
[[ $engine =~ ^([0-9]+)\. && ${BASH_REMATCH[1]} -ge 28 ]] || die 'Docker Engine 28+ required for isolated bridge mode'
log "docker_engine=$engine"
image_id() { dkr image inspect --format '{{.Id}}' "$1" 2>>"$work/producer.log"; }
mysql_image=$(image_id "mysql:$mysql_version") || die 'Trusted MySQL image must already be cached; no pulls'
migration_image=$(image_id ghcr.io/zerolink-m/zerohome:stable) || die 'Trusted migration image must already be cached; no pulls'
[[ $mysql_image =~ ^sha256:[0-9a-f]{64}$ && $migration_image =~ ^sha256:[0-9a-f]{64}$ ]] || die 'Invalid immutable image ID'
actual=$(dkr image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$migration_image" 2>>"$work/producer.log")
[[ $actual == "$revision" ]] || die "Migration image must have exact OCI revision $revision"
[[ $(dkr image inspect --format '{{json (index .Config "Volumes")}}' "$migration_image" 2>>"$work/producer.log") =~ ^(null|\{\})$ ]] ||
    die 'Migration image must not declare volumes'
[[ $(dkr image inspect --format '{{json (index .Config "Volumes")}}' "$mysql_image" 2>>"$work/producer.log") == '{"/var/lib/mysql":{}}' ]] ||
    die 'MySQL image declares an unexpected volume layout'
log "mysql_image_id=$mysql_image migration_image_id=$migration_image image_revision=$actual"

network_attempted=1
network_id=$(dkr network create --label "$label=$run" --driver bridge --internal --ipv6=false \
    --opt com.docker.network.bridge.gateway_mode_ipv4=isolated "$run" 2>>"$work/producer.log") || die 'Cannot create private bridge'
[[ $network_id =~ ^[0-9a-f]{64}$ ]] || die 'Invalid network ID'
[[ $(dkr network inspect --format '{{.Driver}} {{.Internal}} {{.EnableIPv6}} {{index .Options "com.docker.network.bridge.gateway_mode_ipv4"}}' \
    "$network_id" 2>>"$work/producer.log") == 'bridge true false isolated' ]] || die 'Private bridge mode verification failed'
log "network_id=$network_id bridge=internal-isolated"

root_password=$(openssl rand -hex 24)
migration_password=$(openssl rand -hex 24)
mysql_attempted=1
mysql_id=$(dkr create --pull=never --label "$label=$run" --name "$run-mysql" --network "$network_id" --network-alias mysql \
    --no-healthcheck --tmpfs /var/lib/mysql:rw,size=768m --security-opt no-new-privileges \
    -e "MYSQL_ROOT_PASSWORD=$root_password" -e MYSQL_ROOT_HOST=localhost -e MYSQL_INITDB_SKIP_TZINFO=1 \
    -e "MYSQL_DATABASE=$schema" "$mysql_image" mysqld --socket="$donor_socket" --datadir=/var/lib/mysql \
    --mysqlx=OFF --local-infile=OFF --event-scheduler=OFF --skip-name-resolve --partial-revokes=ON \
    2>>"$work/producer.log") || die 'Cannot create donor'
[[ $mysql_id =~ ^[0-9a-f]{64}$ ]] || die 'Invalid donor ID'
log "donor_id=$mysql_id"
dkr inspect --format '{{json .HostConfig}}' "$mysql_id" 2>>"$work/producer.log" | python3 -I -c '
import json, sys
c = json.load(sys.stdin)
sys.exit(any(c.get(k) for k in ("PortBindings", "PublishAllPorts", "Binds", "Mounts", "VolumesFrom", "Privileged"))
         or c.get("Tmpfs") != {"/var/lib/mysql": "rw,size=768m"} or c.get("NetworkMode") not in sys.argv[1:])
' "$network_id" "$run" 2>>"$work/producer.log" || die 'Donor isolation configuration mismatch'
dkr start "$mysql_id" >>"$work/producer.log" 2>&1 || die 'Cannot start donor'
[[ $(dkr inspect --format '{{range .NetworkSettings.Networks}}{{println .NetworkID}}{{end}}' "$mysql_id" 2>>"$work/producer.log") == "$network_id" ]] ||
    die 'Donor must be attached only to the isolated bridge'
[[ $(dkr exec "$mysql_id" stat -f -c %T /var/lib/mysql 2>>"$work/producer.log") == tmpfs ]] || die 'Donor datadir is not tmpfs'

mysql() {
    dkr exec -i -e "MYSQL_PWD=$root_password" "$mysql_id" mysql --no-defaults --no-login-paths \
        --protocol=SOCKET --socket="$donor_socket" --user=root --connect-timeout=3 --commands=OFF --local-infile=0 \
        --batch --raw --skip-column-names "$@"
}
# The entrypoint runs a temporary socket-only server during init. Wait for the final server.
deadline=$((SECONDS + 600))
until [[ $(mysql --execute='SELECT @@skip_networking' </dev/null 2>"$work/readiness.stderr") == 0 ]]; do
    [[ $(dkr inspect --format '{{.State.Running}}' "$mysql_id" 2>>"$work/producer.log") == true ]] || die 'Donor exited at startup'
    (( SECONDS < deadline )) || die 'Donor readiness timed out'
    sleep 1
done
query() { mysql --execute="$1" </dev/null 2>>"$work/producer.log"; }
actual=$(query 'SELECT VERSION()')
[[ $actual == "$mysql_version" ]] || die "Expected exact MySQL $mysql_version"
[[ $(query 'SELECT @@socket, @@datadir') == "$donor_socket"$'\t/var/lib/mysql/' ]] || die 'Unexpected donor socket or datadir'
log "mysql_version=$actual socket=$donor_socket datadir=private-tmpfs"

objects="SELECT (SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA='$schema') +
                (SELECT COUNT(*) FROM information_schema.EVENTS WHERE EVENT_SCHEMA='$schema') +
                (SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA='$schema')"
[[ $(query "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME NOT IN ('information_schema','mysql','performance_schema','sys')") == "$schema" &&
   $(query "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='$schema'") == 0 &&
   $(query "$objects") == 0 ]] || die 'Donor schema is not pristine'
log 'donor_pristine=true'
# No global privileges, grant option, file access or application account. Suppress SQL diagnostics for credential creation.
mysql >/dev/null 2>&1 <<SQL || die 'Creating schema-scoped throwaway migration user failed'
CREATE USER 'schema_migrate'@'%' IDENTIFIED BY '$migration_password';
GRANT SELECT, INSERT, UPDATE, CREATE, ALTER, INDEX, REFERENCES ON staging_go.* TO 'schema_migrate'@'%';
SQL
log 'migration_grants=staging_go:SELECT,INSERT,UPDATE,CREATE,ALTER,INDEX,REFERENCES'

migration_attempted=1
migration_id=$(dkr create --pull=never --label "$label=$run" --name "$run-migrate" --network "$network_id" \
    --user 10001:10001 --cap-drop ALL --security-opt no-new-privileges --read-only --no-healthcheck \
    -e DB_HOST=mysql -e "DB_NAME=$schema" -e DB_USER=schema_migrate -e "DB_PASSWORD=$migration_password" \
    --entrypoint /venv/bin/alembic "$migration_image" upgrade head 2>>"$work/producer.log") || die 'Cannot create migration container'
[[ $migration_id =~ ^[0-9a-f]{64}$ ]] || die 'Invalid migration container ID'
log "migration_id=$migration_id command=alembic_upgrade_head"
dkr start -a "$migration_id" >"$work/migration.log" 2>&1 || die 'Alembic failed or timed out; see private migration.log'
[[ $(dkr inspect --format '{{.State.Status}} {{.State.ExitCode}} {{.State.OOMKilled}}' "$migration_id" 2>>"$work/producer.log") == 'exited 0 false' ]] ||
    die 'Alembic did not exit successfully'
log 'migration_exit=0'
actual=$(query "SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM staging_go.alembic_version")
[[ $actual == "$head_revision" ]] || die "Expected exactly one Alembic revision: $head_revision"
log "alembic_head=$actual"
[[ $(query "$objects") == 0 ]] || die 'Unexpected donor triggers, events or routines'
expected=$(printf '%s\tBASE TABLE\n' "${tables[@]}")
[[ $(query "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA='$schema' ORDER BY CAST(TABLE_NAME AS BINARY)") == "$expected" ]] ||
    die 'Unexpected donor base table inventory'
log "base_tables=${#tables[@]}"

dkr exec -e "MYSQL_PWD=$root_password" "$mysql_id" mysqldump --no-defaults --no-login-paths --protocol=SOCKET \
    --socket="$donor_socket" --user=root --no-data --skip-add-drop-table --skip-add-locks --skip-lock-tables --skip-disable-keys \
    --skip-triggers --skip-events --skip-routines --no-tablespaces --set-gtid-purged=OFF --skip-comments "$schema" \
    >"$work/schema.sql.pending" 2>"$work/dump.stderr" || die 'Schema-only dump failed; see private dump.stderr'
log 'mysqldump_exit=0'

# Require the complete dump to match the server's own CREATE TABLE output and only
# the fixed mysql:8.4.8 mysqldump session prologue/epilogue. This is a gate, not a
# substitute for inspecting the DDL (including defaults, checks and references).
{
    printf '%s\n' 'SET SESSION sql_quote_show_create=1;'
    printf 'SHOW CREATE TABLE `staging_go`.`%s`;\n' "${tables[@]}"
} | mysql --default-character-set=utf8mb4 >"$work/donor-ddl.tsv" 2>>"$work/producer.log" || die 'Cannot read donor metadata'
python3 -I - "$work" "${tables[@]}" >>"$work/producer.log" 2>&1 <<'PY' || die 'Dump failed exact SQL shape check; retain private diagnostics, no approval'
import re
import sys
from pathlib import Path

work = Path(sys.argv[1])
tables = sys.argv[2:]
sql = work / 'schema.sql.pending'
if not 0 < sql.stat().st_size <= 16 << 20:
    raise SystemExit('unexpected dump size')
prologue = b"""/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;
/*!40101 SET @OLD_CHARACTER_SET_RESULTS=@@CHARACTER_SET_RESULTS */;
/*!40101 SET @OLD_COLLATION_CONNECTION=@@COLLATION_CONNECTION */;
/*!50503 SET NAMES utf8mb4 */;
/*!40103 SET @OLD_TIME_ZONE=@@TIME_ZONE */;
/*!40103 SET TIME_ZONE='+00:00' */;
/*!40014 SET @OLD_UNIQUE_CHECKS=@@UNIQUE_CHECKS, UNIQUE_CHECKS=0 */;
/*!40014 SET @OLD_FOREIGN_KEY_CHECKS=@@FOREIGN_KEY_CHECKS, FOREIGN_KEY_CHECKS=0 */;
/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;
/*!40111 SET @OLD_SQL_NOTES=@@SQL_NOTES, SQL_NOTES=0 */;"""
epilogue = b"""/*!40103 SET TIME_ZONE=@OLD_TIME_ZONE */;
/*!40101 SET SQL_MODE=@OLD_SQL_MODE */;
/*!40014 SET FOREIGN_KEY_CHECKS=@OLD_FOREIGN_KEY_CHECKS */;
/*!40014 SET UNIQUE_CHECKS=@OLD_UNIQUE_CHECKS */;
/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;
/*!40101 SET CHARACTER_SET_RESULTS=@OLD_CHARACTER_SET_RESULTS */;
/*!40101 SET COLLATION_CONNECTION=@OLD_COLLATION_CONNECTION */;
/*!40111 SET SQL_NOTES=@OLD_SQL_NOTES */;"""
metadata = (work / 'donor-ddl.tsv').read_bytes().removesuffix(b'\n')
chunks = re.split(rb'(?m)^([a-z_]+)\t(?=CREATE TABLE `)', metadata)
if chunks[0] or chunks[1::2] != [t.encode('ascii') for t in tables]:
    raise SystemExit('SHOW CREATE TABLE inventory mismatch')
start = b'/*!40101 SET @saved_cs_client     = @@character_set_client */;'
charset = b'/*!50503 SET character_set_client = utf8mb4 */;'
end = b'/*!40101 SET character_set_client = @saved_cs_client */;'
statements = prologue.splitlines()
for table, ddl in zip(tables, chunks[2::2], strict=True):
    ddl = ddl.removesuffix(b'\n')
    if not ddl.startswith(f'CREATE TABLE `{table}` (\n'.encode('ascii')) or not re.search(rb'\n\) ENGINE=InnoDB\b', ddl):
        raise SystemExit(f'unexpected table DDL shape: {table}')
    statements.extend((start, charset, ddl + b';', end))
statements.extend(epilogue.splitlines())
if not re.fullmatch(rb'\n*' + rb'\n+'.join(map(re.escape, statements)) + rb'\n+', sql.read_bytes()):
    raise SystemExit('dump differs from exact session allowlist and donor SHOW CREATE TABLE definitions')
print('sql_shape=matched all expected SHOW CREATE TABLE definitions and exact session settings; manual review required')
PY
chmod 400 -- "$work/schema.sql.pending"
candidate_digest=$(digest "$work/schema.sql.pending")
log "candidate_sha256=$candidate_digest"
