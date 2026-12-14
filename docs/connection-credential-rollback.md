# Go connection credentials: provisioning and rollback

## Before enabling writes

- For a new installation, generate 32 cryptographically random bytes once. Inject them as `ZEROHOME_CONNECTION_KEY_HEX` through the deployment secret manager: exactly 64 hexadecimal characters, no prefix, whitespace or trailing newline. Do not use test values, commit the key, log it or generate a new one at startup.
- For an existing installation, recover the original key. Supply the same value to every process creating connections, syncing Tuya inventory or applying Tuya events against that database. A healthy process or readable connection list does not prove that the key works.
- Pause writers and event consumers before cutover. Take a consistent database snapshot, including `connections` and `connection_credentials`. Record the corresponding secret version and application version; back up the key separately under restricted access. Verify that both backups can be restored before resuming writes.

Go creates disabled Tuya and Ufanet connections with public identifiers in `connections.meta` and a single `aes256gcm_v1` envelope in `connection_credentials.credentials`. AES-GCM authenticates the owner ID, connection ID and provider as `connection:v1:<owner>:<id>:<provider>`. Preserve these values and the matching public metadata during restore. Copying ciphertext to a renumbered row is not a migration.

## Failure and recovery

An absent or malformed key stops creation before a transaction starts. A **different valid key** can encrypt new rows but cannot open old ones. There is no key ID, key ring or automatic re-encryption. If a replacement was deployed, freeze writes, preserve both secret versions and snapshot the current database. Restoring the original key alone will not recover rows written under the replacement.

Tuya sync rejects unusable credentials before contacting the provider. Event processing rolls back when a non-NULL credential record cannot be authenticated, even if matching plaintext exists in metadata. Only the legacy event path with no credential value can use legacy metadata; sync does not. Do not delete records, clear credential values or copy secrets into metadata to force a downgrade.

Restore the matching key across all consumers and retry with unchanged records. A corrupt envelope requires an intact backup; a lost key cannot be reconstructed from the database. Without a usable backup, plan to provision credentials again. Switching binaries does not convert encrypted rows to plaintext. If the rollback target cannot read this format, restore a compatible pre-cutover snapshot and its configuration, accounting for writes since that snapshot. These tests do not establish compatibility with older readers or perform a data conversion.

## Offline regression check

`GOMAXPROCS=2 GOPROXY=off go test -count=1 ./internal/store -run '^TestConnectionCredentialRollback$'`

This uses synthetic credentials, scripted SQL and a transport that rejects provider calls. It checks SQL ordering and recovery, not live database durability or deployed secret delivery.
