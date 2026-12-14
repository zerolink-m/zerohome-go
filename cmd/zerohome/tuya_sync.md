# Tuya Cloud inventory sync

## Manual sync (standalone)

Leave `ZEROHOME_TUYA_CLOUD_SYNC` unset, empty or `0` to keep the route unavailable. Only `standalone-v1` enables it; other values fail startup. Run a single ordinary CLI instance with the normal `ZEROHOME_MYSQL_DSN` and schema checks. Supply `ZEROHOME_CONNECTION_KEY_HEX` through secret management (64 hex characters, the same key used to seal the connection). Startup validates the format, not whether the key opens existing records. See [credential recovery](../../docs/connection-credential-rollback.md).

Do not set staging, isolated media, cluster, node or additional `ZEROHOME_TUYA_*` settings. Disable all `ZEROHOME_ALLOW_QUIESCENT_*` deletion opt-ins. The standalone setting is an operator assertion, not a distributed lock.

Only an authenticated owner's `POST /v1/connections/{id}/sync` triggers discovery for an enabled `tuya_cloud` connection. This can update stored switch inventory and connection status. There is no startup sync, polling, event subscription or device command. The request has a 30-second budget, including authentication; each cloud operation is bounded to 15 seconds and inherits cancellation.

Allow direct outbound HTTPS on port 443 to the selected region in `tuya.CloudHosts()`. Only public IPv4 DNS answers are accepted. TLS uses the system trust roots and verifies the fixed hostname. There is no proxy, redirect following, custom endpoint or insecure TLS option. Provider error details are not returned to callers.

## Periodic sync (Linux cluster)

This mode can contact Tuya and change inventory **without an HTTP request**. It is off by default. Use a separate deployment from manual sync, with the same MySQL, key and outbound TLS requirements. Set `CLUSTER_ENABLED` in `global_settings` to the JSON boolean `true`. Supply these process settings:

- `ZEROHOME_CLUSTER_CONNECTION_SYNC=leased-v1`
- `ZEROHOME_CLUSTER_CONNECTION_BINDINGS`: comma-separated `connection_id:owner_id` pairs, e.g. `1:7,2:7`. Use positive decimal IDs, no spaces or leading zeros. Each connection may appear once. Keep the approved set identical across failover peers.
- `ZEROHOME_NODE_ID`: a distinct stable ID per node. Set `ZEROHOME_NODE_IDENTITY_PATH` to an absolute identity file path in a private persistent directory dedicated to the node. Do not copy one node's identity to another.

Leave standalone sync, notifications, session cleanup, motion controls, ICE, recording, media, staging and quiescent deletion settings unset. The node advertises only `connection_sync`. The worker runs under one global lease, with a five-minute sync interval. `/readyz` requires an active lease and database connectivity: a standby can return 503 while `/v1/health` is 200. Do not use readiness as a restart trigger. Readiness is not confirmation of a successful provider request.

## Offline checks (use a clean environment without deployment secrets or integration-test settings)

```sh
export GOPROXY=off GOMAXPROCS=2
go test ./cmd/zerohome
go test -tags staging_media,staging_cluster ./cmd/zerohome
```

On Linux, run `ZEROHOME_STORE_TEST_MYSQLD=/usr/sbin/mysqld go test -race -count=1 -run '^TestTuya' ./cmd/zerohome` to include a disposable MySQL 8 instance. The helper verifies socket-only operation and a fresh data directory. The test uses a schema subset, synthetic sessions and sealed fixture credentials, not an operator DSN. It exercises the configured HTTP handler in memory, including owner-only sync, key rejection, inventory writes and ordinary connection reads. All provider exchanges are injected; DNS, TLS handshakes and live provider access are not tested.
