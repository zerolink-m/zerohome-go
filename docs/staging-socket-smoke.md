# Go staging over a private MySQL socket

Use this fallback when Docker container creation stalls. Run it as an ordinary user on a disposable, non-production Linux host, preferably with outbound access blocked. It does not call Docker, start the Python app, or contact any existing database. It initializes its own MySQL datadir and Unix socket under a private `/tmp/zerohome-socket.*` directory. MySQL TCP and X Protocol are disabled. The Go executable binds an OS-assigned port on `127.0.0.1`; there is no port publishing. Use a host where other local users/processes are trusted: the HTTP port is reachable on that host during the run.

## Run the smoke

Install trusted Oracle MySQL `mysqld` and `mysql` from the 8.4 series (8.4.8 or a newer 8.4 patch release, with client support for `--commands=OFF`), Go **1.26.8**, Bash, GNU coreutils, and Python 3. Use a trusted `PATH`; have an absolute, prepopulated `GOMODCACHE` (defaults to `$HOME/go/pkg/mod`). The Go build is offline and does not read Go user configuration or workspace settings. The runtime does not source `.env` files; the MySQL commands ignore option files, stored login paths and inherited connection variables.

No approved dump is bundled. Obtain the two reviewed files described below, then run from the checkout:

```sh
scripts/staging/socket-smoke.sh \
  --disposable-dump /absolute/path/schema.sql \
  --provenance /absolute/path/schema.provenance
```

For the **ordinary CLI startup gate** without application auth secrets, ICE settings or user fixtures, run in a disposable network namespace with only loopback up. Set `REVIEWED_SHA256` to the lowercase SQL digest obtained independently of the files, not a hash computed from the received pair:

```sh
scripts/staging/socket-smoke.sh --startup-only "$REVIEWED_SHA256" \
  --disposable-dump /absolute/path/schema.sql \
  --provenance /absolute/path/schema.provenance
```

This mode requires the independent digest, sidecar and private import copy to agree. Before inserting the verified revision row, it requires the ordinary binary to exit 1 with the expected missing-revision diagnostic and no listener announcement. With the row restored it checks `/v1/health`, `/v1/version`, and a live CLI database connection via MySQL `performance_schema.threads` (keep instrumentation enabled). It requires a zero exit on SIGTERM within 20 seconds and no remaining CLI connection. This is not the full socket smoke, Compose validation or staging acceptance.

For **ordinary CLI media playback**, use the same reviewed inputs and independent digest, with a trusted `/usr/bin/ffmpeg` supporting lavfi, libx264, HLS and H.264 decoding. The worker requires Linux `close_range(CLOSE_RANGE_CLOEXEC)` support (including sandbox policy) and creates private per-generation scratch under `/tmp`. Run unprivileged with a disposable private `/tmp`, an isolated process tree and a private network namespace with only loopback up:

```sh
scripts/staging/socket-smoke.sh --media "$REVIEWED_SHA256" \
  --disposable-dump /absolute/path/schema.sql \
  --provenance /absolute/path/schema.provenance
```

This runs the startup gate first, then inserts a synthetic owner, session and camera into the imported tables. The script builds both ordinary, untagged binaries offline. The test driver starts `zerohome` with the socket DSN, `ZEROHOME_MEDIA_WORKER=isolated-v1` and camera 42. It starts `zerohome-media-worker` without the DSN, passing generated fMP4 on fd 3, the private synthetic source descriptor on fd 4 and the pipe to the server’s fd 3 on fd 5.

The driver decodes authenticated HTTP fMP4 and HLS responses offline and requires anonymous 401s. It keeps the worker input open until the server exits cleanly on SIGTERM, then terminates and reaps the worker and checks for leaked input readers and surviving worker processes. The script checks SQL disconnect. The camera address is metadata only; no RTSP connection is made. Neither the fixture tests alone nor this gate establishes real camera ingestion, tagged staging, or production readiness.

### Authenticated binary upgrade and rollback

This gate is a separate opt-in, not part of the default socket smoke or the [public-only rehearsal](staging-acceptance.md#disposable-binary-upgrade-and-rollback-public-only). Use the same reviewed export and independent digest as startup-only. Also require local Git history, Python 3.12+, readable `/proc`, executable private `/tmp`, `performance_schema.threads` and a private network namespace with only loopback up.

```sh
GOPROXY=off GOMAXPROCS=2 scripts/staging/socket-smoke.sh --auth-rollback "$REVIEWED_SHA256" \
  --disposable-dump /absolute/path/schema.sql \
  --provenance /absolute/path/schema.provenance
```

The gate archives local `24b5aaf0dfd3ccef8503a04f094ee6b8eaf777c6` and committed checkout `HEAD` (not working-tree edits), builds both ordinary CLIs offline and requires distinct SHA-256 hashes. Both must reject the missing Alembic row before listening. The runner restores the verified row once, then switches the private `current` symlink from the pinned release to HEAD and back without reimporting, restarting MySQL or changing schema. Each launch checks readiness, health, version, the actual `/proc/<pid>/exe` identity and SHA-256, live SQL connections, clean SIGTERM exit and SQL disconnect.

The pinned CLI registers a synthetic account. Its original bearer must still return the same single session ID on HEAD **before login** and again after rollback. Each release logs out a separate login bearer; all previously revoked bearers must return HTTP 401/code `167` on subsequent launches. Anonymous access must also fail. Bearers stay in supervisor memory. Success requires cleanup and proves binary/session compatibility only, not a schema downgrade, data restore or full staging acceptance.

### Missing inputs

Without a reviewed export, `--auth-rollback` reports `auth-rollback=BLOCKED` (exit 2) before building or starting services. If the verified files are unavailable, the gate is **BLOCKED**. Stop. Do not copy data or schemas from a production, shared or otherwise pre-existing database. Do not generate replacement DDL from Go code, use a test schema, edit the dump, or create a provenance file for an unverified export.

## Keep a reviewed export across reboots

On a **dedicated disposable non-production** Docker Engine 28+ host with trusted cached `mysql:8.4.8` and `ghcr.io/zerolink-m/zerohome:stable` images (revision below), use the exporter. It runs migrations from the image, not a Python checkout under `/tmp`. Use Bash, GNU coreutils, OpenSSL and Python 3.10+. Set `DISPOSABLE_SOCKET` to the absolute socket of that daemon only.

```sh
mkdir -m 700 -- "$HOME/private-schema-runs"
scripts/staging/export-schema.sh --disposable-docker-socket "$DISPOSABLE_SOCKET" \
  --output-parent "$HOME/private-schema-runs"
```

Create the parent once on persistent private storage outside any Git checkout. Use an owned mode `0700` directory, a canonical absolute path without symlinks, and trusted ancestors owned by you or root without group/other write access (sticky directories excepted). Each invocation creates a **new** private `zerohome-schema.XXXXXXXX` child, never reuses a run, and prints its diagnostic path. Omitting `--output-parent` keeps the temporary `/tmp` default. Keep the entire run private: diagnostics can contain credentials. Never commit the inputs or logs.

After successful cleanup, record the printed run path and candidate SHA-256 separately. Review the producer log and **all** of `schema.sql.pending` against step 3 below. Only then run the printed `scripts/staging/export-schema.sh --approve "$RUN" "$REVIEWED_SHA256"` command with those recorded values. Approval publishes `schema.sql` and `schema.provenance` without replacing existing outputs. Retain `producer.log` with them and keep the independently recorded digest.

**After reboot:** Restore the approved pair and log together from trusted private storage, verify the producer checks and compare the SQL hash and sidecar with the independently recorded digest before use. If only a successful pending run remains, require the original review marker, log and separately recorded digest, then repeat the full review before approval. For missing, partial, mismatched or untrusted inputs, stop and obtain another trusted set or start a fresh disposable export. Never reconstruct a marker, sidecar or digest from surviving files. A missing Python checkout for other gates must be restored separately from a trusted pinned source; the schema does not replace it.

Run `scripts/staging/export-schema-test.sh` from a Git checkout for offline destination checks only. It does not produce or approve any schema.

## Produce and verify the input on a separate working host

1. On a disposable host, provision a **fresh** MySQL **8.4.8** instance with a new datadir, private networking, no published ports or reused volumes, and the empty `staging_go` database. Run no application servers. On a working Docker host, use the isolation and image checks in [the Docker staging procedure](staging-e2e.md) as the reference; the socket runner never contacts that host.
2. From the trusted local migration image, verify the OCI revision label is exactly `2d9667fa5862e34a8cf7240a017bc40a61cc5a61`. Record the resolved immutable image ID (`sha256:…` from `docker image inspect`) and use **that ID**, not a mutable tag, to run only `alembic upgrade head` with disposable `DB_HOST`, `DB_NAME`, `DB_USER` and `DB_PASSWORD` on the isolated donor network. Verify the migration process exited zero. Query only that donor: require `SELECT VERSION()` = `8.4.8` and `SELECT IF(COUNT(*) = 1, MIN(version_num), '') FROM staging_go.alembic_version` = `49100_device_activity`. Record these checks in the producer's run log. Do not export if any check failed or if the DB was not pristine before migration.
3. Before any smoke fixtures or application activity, export only the table definitions. Run `mysqldump` **inside the fresh donor's MySQL container**, using its private, exact socket and disposable credentials. The example is the command inside the container (set `donor_socket` and `MYSQL_PWD` there to the verified donor socket and throwaway password; do not rely on defaults). Capture stdout to a new private `schema.sql` on the producer host; keep stderr separate and require zero exit status:

   ```sh
   mysqldump --no-defaults --no-login-paths --protocol=SOCKET --socket="$donor_socket" --user=root \
     --no-data --skip-add-drop-table --skip-add-locks --skip-lock-tables --skip-disable-keys \
     --skip-triggers --skip-events --skip-routines --no-tablespaces --set-gtid-purged=OFF \
     --skip-comments staging_go
   ```

   Do not add `--databases` or `--all-databases`. Review the complete SQL, including executable version comments: only expected `staging_go` table DDL and dump session settings, no row data, database selectors, cross-schema references, grants, file I/O, client commands, routines, triggers, events, or views. If the schema or dump cannot meet those constraints, fail closed. Destroy the donor's disposable resources afterward.
4. From the reviewed SQL bytes, compute `sha256sum schema.sql`. In `schema.provenance`, put these seven lines, in order, substituting the actual migration image ID and digest (lowercase hex; no angle brackets). Keep the producer's verified run log with the pair and transfer them via a trusted channel. The sidecar is an operator attestation, not a signature; the loader checks the pins and digest, not the truth of a claim from an untrusted source. Treat the pair as immutable review inputs—do not recompute the digest to make an unexpected file pass.

   ```text
   format=zerohome-socket-smoke-v1
   source=disposable-clean-alembic-upgrade
   image_id=sha256:<64 hex digits>
   image_revision=2d9667fa5862e34a8cf7240a017bc40a61cc5a61
   mysql_version=8.4.8
   alembic_head=49100_device_activity
   sha256=<64 hex digits>
   ```

## What the result means

The loader checks the hash on its private copy and imports it with DDL-only database privileges. Local file loading and MySQL client commands such as `source` and shell escapes are disabled for the import. `--no-data` omits the Alembic row; only after validating the source attestation and loading the table definitions does the runner insert the verified revision and synthetic Go settings into its own database. In default mode it then uses the existing HTTP assertions to check health/version, registration, login, anonymous denial and persisted sessions, authenticated ICE JSON/HMAC, logout and single-session revocation. Go must exit cleanly on SIGTERM. This is not a migration execution on the test host, full staging, a STUN/TURN packet test, or evidence of media/provider/browser parity.

On normal exit, failure or a handled signal the runner stops its own children and removes its private directory, including logs, without printing response bodies or tokens. After a hard kill, inspect only the exact run directory and verify process command lines against that run's datadir or binary before stopping its orphaned processes and deleting that directory. Never kill all MySQL instances or clean up paths with a wildcard.
