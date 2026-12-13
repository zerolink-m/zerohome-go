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

If the verified files are unavailable, stop. Do not copy data or schemas from a production, shared or otherwise pre-existing database. Do not generate replacement DDL from Go code, use a test schema, edit the dump, or create a provenance file for an unverified export.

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

The loader checks the hash on its private copy and imports it with DDL-only database privileges. Local file loading and MySQL client commands such as `source` and shell escapes are disabled for the import. `--no-data` omits the Alembic row; only after validating the source attestation and loading the table definitions does the runner insert the verified revision and synthetic Go settings into its own database. It then uses the existing HTTP assertions to check health/version, registration, login, anonymous denial and persisted sessions, authenticated ICE JSON/HMAC, logout and single-session revocation. Go must exit cleanly on SIGTERM. This is not a migration execution on the test host, full staging, a STUN/TURN packet test, or evidence of media/provider/browser parity.

On normal exit, failure or a handled signal the runner stops its own children and removes its private directory, including logs, without printing response bodies or tokens. After a hard kill, inspect only the exact run directory and verify process command lines against that run's datadir or binary before stopping its orphaned processes and deleting that directory. Never kill all MySQL instances or clean up paths with a wildcard.
