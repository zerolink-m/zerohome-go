# Staging backup and restore smoke

Run this prerequisite before final launch. It verifies that a logical backup of a disposable MySQL database at the pinned Alembic revision can be restored and used by the current Go checkout. A failed or incomplete run does **not** satisfy the prerequisite. This is not a production backup procedure or approval to launch.

## Run

On a non-production Linux Docker host, from the Go checkout:

```sh
./scripts/staging/restore-smoke.sh
```

Requirements: local Docker Engine 28+ at `/var/run/docker.sock`, Go 1.26.8 with cached modules, GNU `timeout` and `sha256sum`, and these trusted **local** images:

| Image | Purpose |
| --- | --- |
| `mysql:8.4.8` | Fresh donor and restore servers; both must report MySQL `8.4.8`. |
| `alpine:3.23.3` | Runs the current locally built Go binary. |
| `ghcr.io/zerolink-m/zerohome:stable` | Must have OCI revision `2d9667fa5862e34a8cf7240a017bc40a61cc5a61`. Runs `alembic upgrade head` on the donor and provides the HTTP probe interpreter. It never runs the Python API. |

The script resolves and uses immutable local image IDs. It does not pull images, fetch Go modules, or read application `.env` files; it ignores the caller's Docker context and configuration. It takes no DSN, dump, credentials, or volume arguments. Both MySQL instances use fresh tmpfs data directories, distinct schemas and synthetic credentials. Only the run-specific internal isolated Docker bridge is used: no published ports, host bind mounts or existing volumes. Docker commands and readiness get at least 600-second budgets; the whole run can take longer. The Go application keeps its normal internal timeouts.

## What counts as a pass

1. Migrate the empty `smoke_donor` schema and require exactly one `alembic_version` row, `49100_device_activity`. Go registers a synthetic account and confirms it has one persisted session via authenticated HTTP.
2. Stop the donor Go process and capture the schema **and** data using `mysqldump --single-transaction`. The dump includes the revision row, password hash and session hash. Record its SHA-256, then stop the donor MySQL process.
3. Start an independent MySQL instance and confirm `smoke_restore` is empty. Verify the checksum and import using a schema-scoped account. No migration, manual revision stamping, or fixture seeding is done on the restore target. Require the exact Alembic revision and byte-compare a deterministic re-dump with the original **before** the HTTP checks can write to the target.
4. Start the same Go binary with a DSN that points only at the restored database. Check health and the restore instance marker, then use the **original** bearer to read the exact pre-backup session ID. Log in with the restored account's existing password and verify the new bearer sees both sessions.

Exit zero with `PASS` means all checks and cleanup succeeded. A nonzero exit means the prerequisite remains open, including when Docker is unavailable, the Go process cannot start, or cleanup cannot be confirmed. This test does not establish production data validity, backup retention, encryption, point-in-time recovery, or recovery time at production scale.

## Evidence and cleanup

Every run prints a private `/tmp/zerohome-restore.*` evidence directory. Keep `run.log`, `provenance.txt`, container states/logs, `backup.sql`, `backup.sha256` and `restored.sql` where available. A failed dump may leave only `backup.sql.partial`; do not treat it as a valid backup. The dumps contain synthetic data, but still contain credential hashes; keep the directory private and remove it when evidence is no longer needed. The script does not retain the plaintext bearer as an evidence file.

The script removes only containers and the internal network with its exact run names and ownership label (`org.zerohome.staging.restore=<run>`). If the daemon was unreachable during cleanup or the runner was hard-killed, confirm that label and the exact printed run name before removing leftovers. The container suffixes are `-donor-db`, `-migrate`, `-donor-api`, `-seed`, `-restore-db`, `-restore-api`, and `-verify`; the network uses the run name itself. Do not prune or use wildcards to remove Docker resources.
