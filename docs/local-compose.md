# Local Go API with external MySQL

Run `deploy/compose.local.yaml` alone, from the Go checkout root, with Docker Compose v2+ and BuildKit. It builds the ordinary non-root `local-test` CLI, not a Python stack or media worker. It creates no database, migrations, volumes or host mounts. **The API can write data.** Use only disposable test data and credentials.

## Isolated offline smoke gate

Run `scripts/compose-smoke.py --check` from the checkout for a daemon-free Compose contract check (including rejection of missing inputs). This is **not** a startup test. For the full gate use a disposable Linux VM with root privileges, Python 3.11+, util-linux `unshare` and `mount`, iproute2, Docker Engine 29 with Compose v2+ and sufficient scratch space for a fresh `vfs` engine under `deploy/`. No running daemon is needed. Use only a trusted checkout and trusted offline inputs; loading images as root is not a sandbox for untrusted archives.

Supply a private directory outside `/run` containing only:

- `schema.sql` and `schema.provenance` from the [reviewed disposable migration export](staging-socket-smoke.md). Keep the producer log and obtain the reviewed SHA-256 independently. The seven-line attestation binds the clean Alembic source, migration image ID, pinned revision, MySQL 8.4.8, head and SQL bytes; it is not a signature. Never regenerate it from an unknown dump.
- `images.tar`: a trusted Docker save archive containing `mysql:8.4.8` and `zerohome-local-test:smoke` (the unmodified Dockerfile `local-test` target for the checkout under test). Verify the archive and build provenance before use. The gate tests this prebuilt CLI, **not** the image build. Do not fetch missing images or export from a shared engine.

```bash
scripts/compose-smoke.py --inputs /absolute/private/bundle --reviewed-sha256 "$REVIEWED_SHA256"
```

Missing prerequisites block the gate; never substitute handcrafted tables or a running server. The runner copies the Compose file into empty scratch space, clears inherited Docker/Compose settings, disables implicit env files, and starts its own daemon with private storage, `/run`, PID, mount and network namespaces. The namespace starts with only loopback, so the bridge has no external uplink and `127.0.0.1:18000` exists only inside the run. There are no builds, pulls, host data mounts or published MySQL ports. A DDL-only account imports the verified bytes into empty tmpfs MySQL. The runner restores the omitted revision row and synthetic settings, then starts the ordinary CLI with a random read-only account.

A full `PASS` requires Compose health, a successful HTTP health envelope via the published port, an active application MySQL session, clean SIGTERM exit, released database connection, external database survival after `down`, and teardown. Errors are nonzero. On failure the private daemon and namespace are discarded with the scratch directory. If interrupted forcibly, discard the disposable VM; do not run cleanup against the default daemon. This gate does not test migrations themselves, writes, or in-flight request draining.

## Manual development (not the isolated gate)

First provide a running MySQL instance on a dedicated user-defined Docker bridge. Only trusted test containers should share it: peers can reach port 8000 directly. The database must already have exactly one `alembic_version` row (`49100_device_activity`) and readable `global_settings`. Use a test account with the DML privileges needed by the routes you exercise. The DSN format is `USER:PASSWORD@tcp(DB_ALIAS:3306)/DATABASE`; use the database's network alias, not `localhost`.

In Bash, supply both inputs explicitly. The commands skip implicit `.env` loading. The DSN is visible to Docker administrators; don't share rendered config, inspect output or shell traces.

```bash
read -rp 'Dedicated MySQL network: ' ZEROHOME_LOCAL_MYSQL_NETWORK
read -rsp 'Disposable MySQL DSN: ' ZEROHOME_LOCAL_MYSQL_DSN; printf '\n'
export ZEROHOME_LOCAL_MYSQL_NETWORK ZEROHOME_LOCAL_MYSQL_DSN
local_api() { docker compose --env-file /dev/null -p zerohome-go-local -f deploy/compose.local.yaml "$@"; }
local_api config --quiet
local_api up --build --wait --wait-timeout 60
curl -fsS http://127.0.0.1:18000/v1/health
```

Compose rejects missing or empty inputs, preventing public-only startup. The CLI checks MySQL revision and settings before listening. `--wait` then requires `GET /readyz` to succeed. This probe pings the configured MySQL pool with a one-second context; repeated failures can mark the container unhealthy. The separate `/v1/health` curl checks HTTP liveness only (`data.status` should be `ok`), even during a database outage. If startup fails, check `local_api ps -a` and `local_api logs api`, correct the test database or inputs, and rerun `up`. There is no restart loop.

Stop in the same shell while the inputs are still set. Init forwards SIGTERM; Compose allows 20 seconds for the CLI's 10-second HTTP drain and cleanup. The external network and database remain intact.

```bash
local_api down
unset ZEROHOME_LOCAL_MYSQL_DSN ZEROHOME_LOCAL_MYSQL_NETWORK
unset -f local_api
```
