# Session HTTP parity

Run from the repository root:

```sh
./scripts/session-parity/run.sh
```

This requires Bash, Go, Python 3, a local Linux Docker daemon, and these images already available locally:

- `ghcr.io/zerolink-m/zerohome:stable`, OCI revision `2d9667fa5862e34a8cf7240a017bc40a61cc5a61` (the revision of the Python baseline snapshot). The runner rejects other revisions and uses the inspected immutable image ID. It runs the image's Python app and migrations, with no source overlay.
- `mysql:8.4.8`. The runner uses the inspected image ID and verifies `SELECT VERSION()`.

The Go CLI is built from the current checkout as a Linux binary. It runs in a separate container with `HOST`, `PORT`, `ZEROHOME_MYSQL_DSN` and `ZEROHOME_TRUST_PROXY_REAL_IP=1` set by the script. The last setting matches Python's trusted private-ingress behavior for synthetic `X-Real-IP` headers. The services share only a uniquely named, internal Docker network; nothing publishes a host port. No external origin, DSN, env file, or existing database is accepted. A new MySQL instance provides two schemas and separate schema-scoped users. Each schema is migrated from scratch via `alembic upgrade head` before it receives identical synthetic fixture data. Containers, the network, anonymous volumes, and the runner's temp directory are removed on exit; existing containers are not used or stopped.

The default run covers:

- `GET /v1/users/{user_id}/sessions`: opaque bearer authentication, owner/admin access versus foreign-user denial, missing and invalid credentials, expired and revoked bearers, scoped listing, sort/offset/limit, search combined with an encoded filter, empty and missing users, and invalid path/query inputs.
- `POST /v1/auth/login` and `/v1/auth/logout`: successful logins with a synthetic Argon2id credential, bad credentials, a missing credentials envelope, bearer use on the protected session list, and rejection after logout.
- `POST /v1/auth/new-refresh`: one-time exchange of a legacy HS256 JWT for an opaque bearer, compatible and incompatible User-Agent changes, idle session expiry, malformed or invalid JWTs, signed JWT expiry, wrong user, and replay rejection.
- `POST /v1/auth/register`: creation, duplicate email rejection, bearer use and logout, and login with the newly registered credentials.

The comparator checks expected statuses and CursedAPI codes, then compares JSON envelopes after validating and normalizing per-response request IDs and timing fields. For lifecycle responses it also compares cache and authentication headers. It reads each disposable MySQL schema to check the stored SHA-256 bearer digests, client IP and User-Agent, session timestamps, refresh's retained session ID and creation time, logout deletion and absence of unintended changes. It validates generated tokens and IDs before normalizing them for comparison. No real credentials or signing keys are used. A failed assertion or response mismatch exits nonzero; JSON differences go to stderr. This does not cover session CRUD, worker timing or rate-limit exhaustion.

Add `--discovery` to also compare protected OPTIONS and schema HTTP responses for anonymous requests, invalid bearers, owners, foreign users and admins. This checks access decisions, stable capability and cache headers, response envelopes, and the complete authorized schema; it validates each advertised schema URL against the requesting origin before normalizing the host for comparison. Add `--python-schema` to export the owner's authorized Python schema `data` object to a private, uniquely named temp JSON file. The runner prints its path and leaves that file for inspection; remove it when finished.

Add `--users` to compare user and admin endpoints using the same real MySQL schemas and synthetic fixtures. It can be combined with `--discovery`.

- `GET /v1/users`: admin pagination and name search, self-scoping for ordinary users, and rejection of advanced filters and sorting by password.
- `POST /v1/users` and `PATCH /v1/users/{id}`: authorization, request envelopes, normalized email and duplicate handling, owner edits, ignored admin-only fields and their warning, admin permission edits, and MySQL persistence. The runner verifies the stored Argon2id hashes against the synthetic password and checks that these writes do not create or alter session identities or digests.
- `POST /v1/users/bulk` and `PATCH /v1/users/bulk/{ids}`: rollback on atomic failure and persistence plus per-item failure reporting in partial mode. No user or settings deletes are attempted.
- `GET /v1/global_settings`, `/v1/global_settings/{key}`, `/v1/nodes`, `/v1/nodes/{node_id}`, and the node's `/node_settings` and `/node_capabilities` subresources: admin-only access, known and missing resources, filtered reads, stored JSON types and revision/cache headers where applicable. The runner checks two intentional differences from Python: Go redacts a synthetic JWT secret as `{"configured": true}` and omits an unrecognized key from the global list. It validates each server's behavior before comparing the remaining fields, without printing the secret. The `--users` suite does not change runtime settings through HTTP.

Add `--config-write` for a separate, optional runtime write check. It covers the four writable global keys (`MOTION_DETECTION_ENABLED`, `MOTION_DEBUG_LOG`, `MOTION_COOLDOWN_SECONDS`, and `NOTIFY_JOB_RETENTION_DAYS`) and `PATCH /v1/nodes/{node_id}/node_capabilities` on the synthetic node. It checks access, invalid or missing resources, rollback, revision and restart metadata, and MySQL and HTTP read-after-write. Both the node capability PATCH response and subsequent GET must return the persisted policy. The suite also checks the intentional difference for `HLS_ENABLED`: Python accepts the write, but Go rejects it without advancing the revision or changing data. It does not test arbitrary runtime writes or node-settings PATCH.

Add `--preferences` to compare personal favorites, tile layout, and camera push settings for an owner and an accepted guest. The fixture has two synthetic cameras (one shared, one private). The suite checks favorite creation, duplicate adds, reordering and deletion; home and camera tile ordering and reset; and push defaults, a partial update, a repeated no-op and read-after-write. It verifies account isolation, denial on a private camera, and the guest's retained push access after the shared camera is disabled. It checks persistence in both schemas and that no notification jobs are queued. Notification workers are disabled; no real devices, connection operations or notification sends are used.

Add `--sharing` to compare a single camera invitation and two share links:

```sh
./scripts/session-parity/run.sh --sharing
```

It can run with `--preferences`; the sharing cases use different resources and verify that the preference suite's pre-accepted invitation remains unchanged.

- `/v1/invitations`: the owner invites the fixture guest, the guest sees and accepts the pending invitation, and the owner reads and revokes it. The suite also checks anonymous create denial, owner accept denial, and guest read denial after revocation.
- `/v1/sharings`: the owner issues a `stream` link for a synthetic camera and a `device_use` link for a synthetic switch, reads each stored link, and revokes it. The guest cannot issue a link for either device or read or revoke the owner's links. A revoked link is no longer readable through the management API.

The suite verifies both HS256 signatures with a disposable signing key and compares decoded claims after checking the exact share ID, issuer user ID, share type, device type and ID, null filename, and 3,600-second lifetime. It validates response IDs and timestamps against each schema's stored rows and checks deletion in MySQL. The runner checks the same non-cacheable response policy on both servers: `Cache-Control: no-store, no-cache, must-revalidate, max-age=0`, `Pragma: no-cache`, and `Expires: 0`. Share JWTs are not printed or written to files; sharing mismatches report field names only, and raw exceptions and failure log tails are withheld to avoid leaking credentials. It does not redeem share tokens, stream media, send notifications, or operate devices. All requests stay on the disposable internal Docker network.

Add `--recordings` to compare local recording reads and recording-share redemption:

```sh
./scripts/session-parity/run.sh --recordings
```

This option also needs host `ffmpeg` with the `lavfi` color source and MPEG-4 encoder. It generates tiny synthetic MP4s under the runner's temp directory, mounts that directory read-only into both API containers at `/parity-recordings`, and sets `ZEROHOME_RECORDING_ROOT=/parity-recordings` only on Go. The two synthetic cameras each have a literal `/parity-recordings/<camera-id>` database path and distinct media. No host media, cameras, external DBs, or real credentials are used.

- The suite checks recording lists, a time-filtered list, and details against the fixture's filenames, sizes, and mtimes. It verifies full and partial MP4 responses (`200`/`206`), exact bytes, media and range headers, and denial for anonymous requests and sessions without access to the other camera.
- It verifies the recording share's HS256 signature, exact camera and filename claims, expiration, and persisted scope. The token can read a byte range of its exact file as a bearer without a session, but cannot read another existing filename on the same camera or the same filename on the other camera. Owner revocation removes the MySQL row and the same token immediately stops working; the owner's session still works.
- Intentional hardening is asserted per server. The suite adds a trailing slash to the fixture camera's DB path and checks that Go rejects the list request while Python accepts it. It then points that path at the other fixture camera's directory: Go rejects list, details, and raw file access even with an otherwise valid signed share. Python returns the other directory's fixture data. Go serves recording files with `Cache-Control: private, no-store`; Python uses a public cache policy for playable MP4s.

The option can run with `--sharing`; it uses separate fixture cameras and runs its share lifecycle after the `--sharing` cases. Share tokens are kept out of request URLs and comparator output, and container log tails are withheld on failure. No video snapshot routes are called.

Verified on pinned Python and MySQL 8.4.8: all 22 recording comparisons passed both standalone and with `--sharing` (24/24 sharing comparisons). Both schemas reached `49100_device_activity`, and session lifecycle and cleanup checks passed. Both commands still exited nonzero because the pre-existing Python `unknown bearer digest` case timed out in the base suite.

Verified with `--discovery --users` on MySQL 8.4.8: both schemas reached Alembic head `49100_device_activity`; all 108 HTTP comparisons passed (19 session list, 10 discovery, 48 user and runtime settings, 31 lifecycle), as did the MySQL persistence and session cleanup checks on both schemas.

A combined `--discovery --users --config-write --preferences --sharing` run on MySQL 8.4.8 passed all 179 HTTP comparisons, including 24 sharing comparisons and the expected `HLS_ENABLED` difference. Both schemas' persistence and session cleanup checks passed.
