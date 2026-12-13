# Local Go API with external MySQL

Run `deploy/compose.local.yaml` alone, from the Go checkout root, with Docker Compose v2+ and BuildKit. It builds the ordinary non-root `local-test` CLI, not a Python stack or media worker. It creates no database, migrations, volumes or host mounts. **The API can write data.** Use only disposable test data and credentials.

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

Compose rejects missing or empty inputs, preventing public-only startup. The CLI checks MySQL revision and settings before listening. `--wait` then requires a successful HTTP probe (`data.status` should be `ok` in the curl response). **After startup `/v1/health` is liveness only**: a later database outage won't necessarily turn it unhealthy. If startup fails, check `local_api ps -a` and `local_api logs api`, correct the test database or inputs, and rerun `up`. There is no restart loop.

Stop in the same shell while the inputs are still set. Init forwards SIGTERM; Compose allows 20 seconds for the CLI's 10-second HTTP drain and cleanup. The external network and database remain intact.

```bash
local_api down
unset ZEROHOME_LOCAL_MYSQL_DSN ZEROHOME_LOCAL_MYSQL_NETWORK
unset -f local_api
```
