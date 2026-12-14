# Manual Tuya Cloud inventory sync

Leave `ZEROHOME_TUYA_CLOUD_SYNC` unset, empty or `0` to keep the route unavailable. Only `standalone-v1` enables it; other values fail startup. Run a single ordinary CLI instance with the normal `ZEROHOME_MYSQL_DSN` and schema checks. Supply `ZEROHOME_CONNECTION_KEY_HEX` through secret management (64 hex characters, the same key used to seal the connection). Startup validates the format, not whether the key opens existing records. See [credential recovery](../../docs/connection-credential-rollback.md).

Do not set staging, isolated media, cluster, node or additional `ZEROHOME_TUYA_*` settings. Disable all `ZEROHOME_ALLOW_QUIESCENT_*` deletion opt-ins. The standalone setting is an operator assertion, not a distributed lock.

Only an authenticated owner's `POST /v1/connections/{id}/sync` triggers discovery for an enabled `tuya_cloud` connection. This can update stored switch inventory and connection status. There is no startup sync, polling, event subscription or device command. The request has a 30-second budget, including authentication; each cloud operation is bounded to 15 seconds and inherits cancellation.

Allow direct outbound HTTPS on port 443 to the selected region in `tuya.CloudHosts()`. Only public IPv4 DNS answers are accepted. TLS uses the system trust roots and verifies the fixed hostname. There is no proxy, redirect following, custom endpoint or insecure TLS option. Provider error details are not returned to callers.

Offline checks (use a clean environment without deployment secrets or integration-test settings):

```sh
export GOPROXY=off GOMAXPROCS=2
go test ./cmd/zerohome
go test -tags staging_media,staging_cluster ./cmd/zerohome
```

The Tuya CLI tests inject synthetic exchanges. They do not verify a live MySQL installation, DNS, a TLS handshake or provider access.
