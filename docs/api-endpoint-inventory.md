# API endpoint inventory

Static source comparison: Python `2d9667fa5862e34a8cf7240a017bc40a61cc5a61` (ZeroHome 5.5.2) vs. Go `59648c7a0441cd9b29d19dacabc796ab0c6c35d7`. This is a routing inventory, **not a live parity result**. A mounted route can still differ in authorization, envelopes, validation, side effects, resource lifecycle, or wire behavior. No service, database, Docker container, or provider was contacted for this inventory. [Service parity](parity.md) and [session parity](session-parity.md) describe separate, narrower checks.

## Integration changes since the baseline

The counts and classifications **below this section are historical**, frozen at `59648c7`. Use this delta when planning work; do not infer client compatibility from route registration.

| Area | Available since the baseline | Remaining boundary |
|---|---|---|
| Accounts and cameras | Bulk user deletion; bulk camera PATCH and DELETE | Metadata updates only. Deletion requires the corresponding `ZEROHOME_ALLOW_QUIESCENT_USER_DELETE` or `ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE` opt-in and dependency checks. |
| Switches | Item GET, single/bulk POST, bulk PATCH and gated bulk DELETE | GET reads stored state. The Tuya Local observer does not implement the `/open` or `/state` commands. |
| Connections | Single/bulk POST, bulk name PATCH and gated single/bulk DELETE | Creation requires an explicit disabled state and a credential key. Owner-only [manual Tuya sync](../cmd/zerohome/tuya_sync.md) is available for enabled connections with `ZEROHOME_TUYA_CLOUD_SYNC=standalone-v1`; it does not activate disabled connections. See [credential rollback](connection-credential-rollback.md). |
| Configuration and stats | Selected node settings PATCH, auth/config discovery, aggregate statistics and admin-only statistics schemas | Unmeasured counters can be null; recording totals require a trusted root. |
| Public documentation | Ordinary server: `GET /v1/openapi.json`, `/v1/cursedapi.md` and `/v1/docs` are generated from the same public contracts | Five health/version/config operations plus login and registration when accounts are enabled. The HTML view is static, not Swagger UI. Protected operations are intentionally excluded. |
| Protected discovery | `OPTIONS` and schema GET for camera, switch, connection and motion event list/detail reads | Visibility is checked without updating the session. This does not advertise bulk changes, provider sync, motion controls or deletion. |
| Camera media | Ordinary Linux CLI can receive one isolated worker's fMP4 and HLS; `supported_streams` advertises fMP4 when ready | No automatic camera capture. Snapshot extraction and WebRTC still need explicitly supplied sources. PTZ and Ufanet archive fixtures are not ordinary CLI integrations. |
| Motion | Photo GET with a configured local or S3 source; ordinary `DELETE /v1/motion_events/{event_id}` with `ZEROHOME_ALLOW_QUIESCENT_MOTION_EVENT_DELETE=1` | Isolated MySQL only: metadata without photos, recipients or pending work; requires an empty notification queue including history. No storage cleanup or Python parity claim. |
| Motion controls | `ZEROHOME_ENABLE_CAMERA_MOTION_CONTROL=1` enables `GET /v1/cams/{id}/motion/status` and `POST` to `motion/start` and `motion/stop` for eligible local cameras | Reports persisted pause intent. GET also returns the current motion lease’s `motion_active` flag (null if unknown), not worker liveness. Not available in staging or isolated worker mode. See [the provisional contract](../README.md#управление-детекцией-движения). |

See the [CLI configuration](../README.md), [HTTP dispatcher](../internal/httpapi/server.go) and [startup code](../cmd/zerohome/main.go) for the distinction between an injected adapter and an enabled endpoint.

## What the status means

- **Core** — mounted by ordinary `cmd/zerohome` without a database. With no DSN this is the only application-operation set.
- **DB** — mounted by ordinary `cmd/zerohome` with `ZEROHOME_MYSQL_DSN`, an initialized compatible database, and successful account setup. See [`configureService`](../cmd/zerohome/main.go) and the [`ServeHTTP` dispatch](../internal/httpapi/server.go). A comma-separated method list means each method independently has the stated status.
- **Opt-in** — mounted by ordinary `cmd/zerohome` only with the DB setup plus the specified feature gate. **Stub** — dispatched in DB mode but valid, authorized requests return an explicit unavailable error.
- **Fixture** — matching method/template can be exercised only with a staging or test dependency at this revision; the ordinary CLI does not configure it. The isolated Linux CLI media-pipe mode mounts the synthetic fMP4/HLS subset; it cannot be combined with the other staging opt-ins. The separate Linux CLI cluster staging mode exposes only `GET /v1/health` and `GET /v1/version` on its HTTP listener (`newStagingClusterHandler`); it is not DB-mode application routing.
- **Missing** — no Go operation for that Python method/template. A broad parameter match, a validation error, a provider library, or a method mentioned in `Allow` does not count.

## Python application operations

Of 124 Python method/path pairs: **87 are mounted with operation handlers** (5 Core, 74 DB, 8 Opt-in), **5 are mounted stubs**, **9 are fixture-only**, and **23 are missing**. Discovery, framework routes, and Go-only fixtures are counted separately from this table.

Paths use Python's parameter names. Python evidence is under `app/routers` at the pinned revision; the table uses the routers included by `app/main.py:create_app`, including the shared `cams` router and nested `assignments_router`. Health/version come from `register_cursed_routes`, not the unused legacy `service.router` decorators. The session and connection list operations come from their CursedAPI `add_resource(... operations={"list"})` registrations. The last column names Go source files under `internal/httpapi` unless otherwise noted. Discovery and framework endpoints are listed separately below.

| Method | Python path | Go status | Go evidence / limits |
|---|---|---|---|
| GET | `/v1/health` | Core | `server.go` |
| GET | `/v1/version` | Core | `server.go` |
| GET | `/v1/config` | Core | `client_config.go` |
| GET | `/v1/config/frontend` | Core | `client_config.go` |
| GET | `/v1/config/time` | Core | `client_config.go` |
| GET | `/v1/config/frontend/supported_streams` | Missing | Intentionally omitted in `client_config.go` |
| POST | `/v1/auth/register` | DB | `auth.go` |
| POST | `/v1/auth/login` | DB | `auth.go` |
| POST | `/v1/auth/new-refresh` | DB | `auth.go` |
| POST | `/v1/auth/logout` | DB | `auth.go` |
| GET, POST | `/v1/users` | DB | `user_list.go`, `user_create.go` |
| POST | `/v1/users/bulk` | DB | `user_create.go` |
| GET, PATCH | `/v1/users/bulk/{ids}` | DB | `user_read.go`, `user_patch.go` |
| DELETE | `/v1/users/bulk/{ids}` | Missing | `user_delete.go` only handles a single ID |
| GET | `/v1/users/me` | DB | `user_read.go` |
| GET, PATCH | `/v1/users/{id}` | DB | `user_read.go`, `user_patch.go` |
| DELETE | `/v1/users/{id}` | Opt-in | `user_delete.go`; `ZEROHOME_ALLOW_QUIESCENT_USER_DELETE=1` |
| GET | `/v1/users/{user_id}/sessions` | DB | Generated list on Python; `server.go`, `sessions.go` on Go |
| GET, DELETE | `/v1/users/{user_id}/sessions/{id}` | DB | `session_items.go` |
| GET, DELETE | `/v1/users/{user_id}/sessions/bulk/{ids}` | DB | `session_items.go` |
| GET, POST | `/v1/cams` | DB | `camera_read.go`, `camera_create.go` |
| POST | `/v1/cams/bulk` | DB | `camera_create.go` |
| GET | `/v1/cams/bulk/{ids}` | DB | `camera_read.go` |
| PATCH, DELETE | `/v1/cams/bulk/{ids}` | Missing | `camera_patch.go`, `camera_delete.go` only handle a single ID |
| GET, PATCH | `/v1/cams/{id}` | DB | `camera_read.go`, `camera_patch.go`; patch is scoped to the ported fields |
| DELETE | `/v1/cams/{id}` | Opt-in | `camera_delete.go`; `ZEROHOME_ALLOW_QUIESCENT_CAMERA_DELETE=1` |
| GET | `/v1/cams/{id}/stream` | Fixture | `camera_stream.go`; synthetic fMP4 in CLI media-pipe mode and test setups; standard CLI supplies neither stream source |
| GET | `/v1/cams/{id}/hls/playlist.m3u8` | Fixture | `hls_local.go` (CLI synthetic media-pipe), `ufanet_hls_fixture.go` (test injection) |
| GET | `/v1/cams/{id}/hls/{segment}` | Fixture | Same as playlist; staged HLS assets only |
| GET | `/v1/cams/{id}/hls/archive/playlist.m3u8` | Fixture | Ufanet test injection only (`ufanet_hls_fixture.go`) |
| GET | `/v1/cams/{id}/hls/archive/resource/{key}` | Fixture | Ufanet test injection only (`ufanet_hls_fixture.go`) |
| GET, POST | `/v1/cams/{id}/ptz` | Fixture | `ptz_fixture.go`; test-injected ONVIF client for a fixture camera |
| GET | `/v1/cams/{id}/snapshot` | Missing | Recording snapshot is a separate route |
| WEBSOCKET | `/v1/cams/{id}/webrtc` | Fixture | `webrtc_ws.go`; source provided by test wrappers, not the CLI |
| GET | `/v1/cams/{id}/recordings` | Opt-in | `recording_read.go`; `ZEROHOME_RECORDING_ROOT` |
| GET | `/v1/cams/{id}/recordings/{recording_id}` | Opt-in | `recording_read.go`; `ZEROHOME_RECORDING_ROOT` |
| GET | `/v1/cams/{id}/recordings/{recording_id}/file` | Opt-in | `recording_file.go`; `ZEROHOME_RECORDING_ROOT`, local file delivery |
| GET | `/v1/cams/{id}/recordings/{recording_id}/snapshot` | Opt-in | `recording_snapshot.go`; `ZEROHOME_RECORDING_ROOT` and Linux; successful extraction also needs `ffmpeg` |
| GET | `/v1/cams/{cam_id}/motion_events` | DB | `motion_read.go` |
| GET | `/v1/motion_events/{event_id}` | DB | `motion_read.go` |
| GET | `/v1/motion_events/{event_id}/photo` | Fixture | `motion_photo.go`; local store is injected in tests only |
| DELETE | `/v1/motion_events/{event_id}` | Missing | No delete dispatch |
| GET | `/v1/cams/{cam_id}/motion/status` | Missing | No lifecycle dispatch |
| POST | `/v1/cams/{cam_id}/motion/start` | Missing | No lifecycle dispatch |
| POST | `/v1/cams/{cam_id}/motion/stop` | Missing | No lifecycle dispatch |
| GET | `/v1/switches` | DB | `switch_read.go` |
| GET | `/v1/switches/bulk/{ids}` | DB | `switch_read.go` |
| GET | `/v1/switches/{switch_id}` | Missing | `switch_read.go` only handles list and bulk reads |
| PATCH | `/v1/switches/{switch_id}` | DB | `switch_write.go`; metadata mutation, not state control |
| DELETE | `/v1/switches/{switch_id}` | Opt-in | `switch_delete.go`; `ZEROHOME_ALLOW_QUIESCENT_SWITCH_DELETE=1` |
| POST | `/v1/switches` | Missing | No create dispatch |
| POST | `/v1/switches/bulk` | Missing | No create dispatch |
| PATCH, DELETE | `/v1/switches/bulk/{ids}` | Missing | `switch_write.go`, `switch_delete.go` only handle a single ID |
| POST | `/v1/switches/{id}/open` | Missing | No matching switch-control dispatch |
| POST | `/v1/switches/{id}/state` | Missing | Tuya fixture has a different URL and request flow |
| GET | `/v1/connections` | DB | Generated list on Python; `connection_read.go` on Go |
| GET | `/v1/connections/bulk/{ids}` | DB | `connection_read.go` |
| GET | `/v1/connections/{connection_id}` | DB | `connection_read.go` |
| PATCH | `/v1/connections/{connection_id}` | DB | `connection_patch.go`; display name only (`internal/store/connection_patch.go`) |
| POST | `/v1/connections` | Missing | No create dispatch |
| POST | `/v1/connections/bulk` | Missing | No create dispatch |
| PATCH, DELETE | `/v1/connections/bulk/{ids}` | Missing | No bulk mutation dispatch |
| DELETE | `/v1/connections/{connection_id}` | Missing | No delete dispatch |
| POST | `/v1/connections/{connection_id}/sync` | Missing | No sync dispatch |
| GET, POST | `/v1/invitations` | DB | `invitation_read.go`, `invitation_write.go` |
| GET | `/v1/invitations/pending` | DB | `invitation_read.go` |
| GET, DELETE | `/v1/invitations/{id}` | DB | `invitation_read.go`, `invitation_write.go` |
| GET, DELETE | `/v1/invitations/bulk/{ids}` | DB | `invitation_read.go`, `invitation_bulk_delete.go` |
| POST | `/v1/invitations/bulk` | DB | `invitation_bulk_create.go` |
| POST | `/v1/invitations/{id}/accept` | DB | `invitation_write.go` |
| POST | `/v1/invitations/{id}/decline` | DB | `invitation_write.go` |
| GET, POST | `/v1/sharings` | DB | `share.go` |
| GET, DELETE | `/v1/sharings/{id}` | DB | `share.go` |
| GET, DELETE | `/v1/sharings/bulk/{ids}` | DB | `share.go` |
| POST | `/v1/sharings/bulk` | DB | `share.go` |
| GET, POST | `/v1/favorites` | DB | `personalization.go` |
| PUT | `/v1/favorites/order` | DB | `personalization.go` |
| DELETE | `/v1/favorites/{id}` | DB | `personalization.go` |
| GET | `/v1/tile-layout` | DB | `personalization.go` |
| PUT | `/v1/tile-layout/{area}` | DB | `personalization.go` |
| GET, PATCH | `/v1/cams/{cam_id}/push_settings` | DB | `push_settings.go` |
| GET, PATCH | `/v1/switches/{switch_id}/push_settings` | DB | `push_settings.go` |
| GET | `/v1/global_settings` | DB | `runtime_read.go` |
| GET, PATCH | `/v1/global_settings/{key}` | DB | `runtime_read.go`, `runtime_patch.go`; Go write allowlist in `internal/store/runtime_patch.go` |
| GET | `/v1/nodes` | DB | `node_read.go` |
| GET | `/v1/nodes/{node_id}` | DB | `node_read.go` |
| GET | `/v1/nodes/{node_id}/node_settings` | DB | `node_read.go` |
| PATCH | `/v1/nodes/{node_id}/node_settings` | Missing | `node_patch.go` mounts capabilities only |
| GET, PATCH | `/v1/nodes/{node_id}/node_capabilities` | DB | `node_read.go`, `node_patch.go` |
| GET | `/v1/cluster` | DB | `cluster_read.go`; status read, not worker startup |
| GET | `/v1/assignments` | DB | `cluster_read.go` |
| GET | `/v1/assignments/{function}/{resource_id}` | DB | `cluster_read.go` |
| GET | `/v1/stats` | Stub | `stats.go`; Cursed code `353`, aggregate unavailable |
| GET | `/v1/stats/cameras` | Stub | `stats.go`; `353` |
| GET | `/v1/stats/recordings` | Stub | `stats.go`; `353` |
| GET | `/v1/stats/motion` | Stub | `stats.go`; `353` |
| GET | `/v1/stats/users` | Stub | `stats.go`; `353` |
| GET | `/v1/stats/system` | DB | `stats.go`; Go process metrics, not host-wide Python metrics |
| GET | `/v1/stats/streams` | DB | `stats.go`; Process-local totals count live fMP4 responses, connected WebRTC peers and live HLS episodes, not unique humans. HLS counts camera/session or camera/share pairs with a successful segment delivery less than 30 seconds ago (most recent 4096); legacy is unknown (`null`). |
| GET | `/v1/stats/errors` | DB | `stats.go`; process-local counters |
| GET | `/v1/stats/performance` | DB | `stats.go`; process-local counters |
| GET | `/v1/webrtc/ice` | Opt-in | `webrtc_ice.go`; `ZEROHOME_ENABLE_ICE_CONFIG=1`; does not mount WebRTC signaling |

## Discovery, framework, and Go-only surface at `59648c7`

- Python `app/core/cursed_api.py:integrate_contracts` mounts `GET /v1/_cursed/schema/{operation_path:path}` and generated per-path `OPTIONS` for declared contracts. `app/core/middleware.py` also serves legacy `OPTIONS` via introspection; this is broader than Go's explicit discovery. Go has `OPTIONS` only for health, version, and the DB-backed session list. Its schema GETs are only `/v1/_cursed/schema/v1/health`, `/v1/_cursed/schema/v1/version`, and `/v1/_cursed/schema/v1/users/{user_id}/sessions`. Auth/config may advertise `OPTIONS` in `Allow` for errors; that does not make discovery available. Policy and schema equivalence are not inferred.
- Python exposes `GET /v1/openapi.json`, `GET /v1/docs`, the framework's default Swagger OAuth redirect (`/docs/oauth2-redirect`), and `GET /v1/cursedapi.md`. Go mounts none of them. Framework-generated methods, generic error handling, and trailing-slash redirect behavior are outside the application-operation count.
- Go-only fixture: `GET` and `POST /v1/fixtures/tuya/switches/{switch_id}/state` for one configured synthetic switch (`tuya_fixture.go`, test injection). Neither maps to an equivalent method/path on Python. The CLI cluster TCP relay and worker pipes are not HTTP endpoints.

## Historical priorities at `59648c7` (see the integration changes above before planning)

1. **Wire real camera media and lifecycle.** In ordinary Go CLI mode there is no live stream, HLS origin/provider, WebRTC signaling source, PTZ, live snapshot, or supported-streams advertisement. Motion metadata reads do not provide motion controls or photo delivery. Verify end-to-end auth/share access and lifecycle effects with real, isolated services before advertising capabilities.
2. **Implement provider and device workflows.** Connection provisioning, deletion, bulk mutations and manual sync are absent, and the mounted connection patch is name-only. Switch item state, `open`/`state` actions and creation are absent; the Tuya fixture does not exercise those URLs. Bulk user/camera/switch deletion and bulk camera/switch patch are also absent; single deletes require quiescent opt-ins, not live cleanup orchestration.
3. **Close discovery and operations gaps.** Most routes lack OPTIONS/schema on Go, there is no generated OpenAPI/contract doc, node settings PATCH is absent, and five stats routes are explicit stubs. Cluster read endpoints and the isolated cluster staging runner do not establish normal CLI worker integration or production lifecycle equivalence.

## How to repeat the audit without starting services

```sh
git -C /tmp/zerohome-study.mv9c1T/python rev-parse '2d9667f^{commit}'
git -C /opt/zerohome-worktrees/test/api-parity rev-parse '59648c7^{commit}'
git -C /tmp/zerohome-study.mv9c1T/python show 2d9667f:app/main.py
git -C /tmp/zerohome-study.mv9c1T/python grep -nE 'APIRouter\(|include_router|^@[[:alnum:]_]+\.(get|post|patch|put|delete|websocket)\(|add_resource\(|public_action\(' 2d9667f -- app/routers
git -C /opt/zerohome-worktrees/test/api-parity show 59648c7:internal/httpapi/server.go
git -C /opt/zerohome-worktrees/test/api-parity show 59648c7:cmd/zerohome/main.go
git -C /opt/zerohome-worktrees/test/api-parity grep -nE '\.(fixtureCameraStream|localHLS|streamManager|webRTCSource|motionPhotoStore|motionPhotoLegacyStore|fixturePTZ|fixtureTuya|fixtureUfanetHLS)[[:space:]]*=' 59648c7 -- '*.go'
```

Follow each Python include/prefix and generated registration, then trace each Go dispatch through its method/path checks and constructor/caller. Treat code under `*_test.go` as fixture evidence, not startup wiring. The grep commands locate evidence; they are not a route parser or parity test.
