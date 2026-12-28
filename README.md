# nmem Edge

[![ci](https://github.com/DavidMusk93/nmem-edge/actions/workflows/ci.yml/badge.svg)](https://github.com/DavidMusk93/nmem-edge/actions/workflows/ci.yml)

The configured `nmem-edge` gateway advertises the complete 74-tool nmem
`0.10.137` MCP contract and forwards reads and writes to the owner.
An unavailable owner activates the complete SQLite query backup and, for
locally supported mutations, a durable local transaction plus outbox so agents
can keep writing during an owner outage. Owner recovery replays queued effects
through the owner MCP with acknowledgement and checkpoint, while the ostore
delta lane remains the steady-state remote-to-edge freshness path.
Standalone and audited local-owner modes retain the full local tool engine.

The local engine and synchronization replay contract remain the supported
63-tool subset of `0.10.116`. New owner-only tools, including the `artifact_*`
API and `read_skill_file`, require a reachable owner and have no local backup.
Removed APIs such as `library_add`, `query_sources` and `read_source_content`
are no longer advertised in gateway mode. The gateway preserves and validates
`memory_update.expected_revision`, `memory_delete.expected_memory_id(s)` and
`report_skill_outcome.request_id` before forwarding them; these owner-only
guards also require the owner during an outage instead of being silently
dropped by a local write.

The local adaptation covers these current owner changes:

| Tool | Local behavior |
| --- | --- |
| `memory_add` | Omitted intent keeps legacy authored behavior. Explicit `write_intent={"version":1,"kind":"authored"}` is validated and preserved in the outbox. `source_derived` requires authoritative server assessment and is rejected before receipt replay or any local write; call the owner directly for either assessment mode. |
| `thread_fetch_messages`, `search_thread_messages` | Accept the exact `nowledgemem://thread/by-id/…` reference emitted by `thread_search`. It takes precedence over the `thread_id` hint, selects a physical storage row within the authenticated Space, and never falls back when invalid or missing. Message selection happens before the 4,096-message bound. |
| `read_context_bundle` | JSON omits the duplicate Markdown projection by default. `include_rendered_markdown=true` adds `rendered_markdown` from the same compiled manifest used by `format=markdown`. |
| `list_crystals` | Accepts the authenticated `space_id`, retains older and archived versions, excludes tombstones, and counts the full matching inventory before pagination. The edge always uses its bound Space, including when the argument is omitted. |

Normalized supported and full owner fixtures are retained under
`tests/fixtures/`; the previous `0.10.91` fixture remains for drift regression.

### Role: local gateway + cache

The edge is the host's **gateway and cache** for nmem. In production it keeps
the former shim's explicit listener set on port `14242`: loopback, the
`docker0` address used by containers, and the host `eth0` IPv6 address used by
remote Trae. It does not use a wildcard bind. Existing host and container
clients therefore keep their endpoints. With an owner configured and
`production_owner=false`, ordinary reads and writes execute on that owner.
Queries fall back to a complete, owner-bound replica on transport or server
failure. The same owner-unavailable condition lets locally supported mutations
commit in the local transaction and durable outbox; they return
`execution_source=local`, `fallback_mode=owner_unavailable` and a `queued`
remote convergence clock. Authentication, authorization, schema and domain
errors remain errors, owner-only tools have no local backup, and a dispatched
write with an unknown outcome is never replayed locally or on another transport.
A separate outbox worker replays queued effects after owner recovery using
remote MCP acknowledgement and checkpoint without downloading a full export;
an ambiguous exact effect still requires snapshot verification.
Direct calls check the requested tool's compatibility, so a removed unrelated
tool does not block it. Each negotiated owner session checks all current tools,
including owner-only reads and mutations, before dispatch. New optional
top-level arguments preserve the pinned
contract; existing constraints, required arguments and safety annotations must
still match. The synchronization replayer retains its global contract gate.

The gateway prioritizes user writes through durable targeted read-repair.
It discovers new records through `/fs/find` record-time windows and opaque
pagination, and refreshes targets from retained Timeline events. These APIs do
not provide a complete CDC log. IDs and continuation cursors commit together;
failed reads and process restarts retain the work. A newer invalidation prevents
an older response from clearing its task.

### Delta sync through an object store

The steady-state freshness path is a **record-level delta lane** that does not contact
the owner at all: the owner's backup tool publishes only the records that changed into
an object store (`delta/<ts>/`, 5–40 KB per run, committed atomically), the edge pulls
those packs and applies them as canonical rows, label rows, edges, search projections
and tombstones in one transaction. A notification (`POST /internal/ostore/notify`) wakes
the lane as soon as a pack lands; polling is the fallback. The 18.6 MB daily export is
then only a repair path — weekly bases are imported from the object store, and the
full-export interval is pushed out to 30 days when the lane is configured. See
[docs/ostore-sync.md](docs/ostore-sync.md).

```text
owner backup run -> delta/<ts>/records.jsonl.gz ──▶ ostore lane
                 -> base/<ts>/nmem-export.zip   ──▶ Store::apply_delta / import_archive
   webhook ──────────────────────────────────────▶ POST /internal/ostore/notify
```

Full export is a fallback (`NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS=86400`).
The persistent attempt clock limits it to once per rolling 24 hours even after
failure or restart; shorter settings are clamped. An independent worker prevents
export latency from blocking new user memories. Full backup completion and the
latest applied delta have separate metadata; neither promises global freshness.

The older *shadow* framing (edge parked on `127.0.0.1:14243` while a separate
Python gateway owns `14242`) is still supported for an audited cutover:
`production_owner` pins the edge to `14242`, and the owner-authorized spool path
(`authorize-activation`) remains available. The gateway/cache role needs no
takeover attestation. `NMEM_EDGE_REMOTE_WRITES_ENABLED` permits direct owner
writes and enables durable local write fallback with outbox replay in gateway
mode; without it gateway writes are disabled. Previously accepted local receipts,
intents and conflicts remain preserved for operator recovery.

### Space metadata is cached, not exported

The owner's export contract carries objects plus `settings/agent_profiles` and
`settings/rules` — but **no space profiles**. Without help the edge can only
synthesize `{id, key, display_name, retrieval_mode}` for `list_spaces` /
`get_space_profile`, which is why a client can see an apparently empty space
while thousands of memories sit in it.

Normal space queries return the owner's answer directly. During periodic
refresh, the gateway also asks for `list_spaces` and caches the answer as a local `Setting` object
(`setting_space_profiles`, with `fetchedAtUnixMs`). Those tools then serve the
owner's own `name`, `aliases`, `description`, `icon`, `instructions`,
`sharedSpaceIds`, `defaultRetrievalMode`, `usage`, and `hasProfile`, merged with
any locally observed spaces, and report `cachedAtUnixMs`. When the owner is
unreachable the last cached copy is served; when nothing has been cached the
response says `hasProfile: false` instead of inventing a profile. Tools without
a Space argument require the upstream session's proven default Space to match
the authenticated downstream Space. The gateway never manufactures identity
headers or an owner agent profile.

## Architecture

```text
MCP client -> authenticated session -> pinned schema + Space guard -> owner MCP
                                                        |
                                              failed query only
                                                        v
                                                SQLite query backup

owner write -> durable target -> scoped owner read -> fenced cache + search update
record window / Timeline -> durable ids + cursor -> targeted reads
object store deltas -> record apply + tombstones -> cursor (freshness, no owner read)
owner unavailable -> local mutation + durable outbox -> owner recovery replay
daily attempt cap -> independent full fallback -> durable full backup clock
```

The following transaction engine remains available for standalone and audited
local-owner operation:

```text
MCP client
    |
    v
Axum /mcp -----> session and authorization checks
    |                         |
    v                         v
63-tool registry ------> optional model provider
    |
    v
SQLite transaction
    +--> canonical objects and relationships
    +--> FTS5 search projection
    +--> operation receipt and event
    +--> outbox or tombstone
                |
                v
       batched sync pipeline
       export -> plan -> apply
          -> checkpoint -> verify
          |             |
          v             v
      Tailscale     Cloudflare
          \             /
           v           v
             remote nmem

GET /healthz  liveness only
GET /readyz   structured local readiness
GET /metrics  bounded Prometheus exposition
GET /debug/sync         bounded pipeline state
GET /debug/sync/events  bounded progress event stream
GET /debug/sync/ui      local operator dashboard
GET /debug/operations/{operation_id}  scoped two-clock mutation status
```

In local-authoritative and gateway outage fallback paths, a successful mutation
response means the canonical change, projections, operation evidence, and
outbox intent committed in one transaction. Synchronization network I/O never
occurs inside that transaction. MCP `_meta.nmem-edge.mutation` names the
committed local generation and timestamp separately from remote convergence
evidence. Remote state is one of `queued`, `attempting`, `observed`, `verified`,
`conflicted`, or `stalled`; acknowledgement plus checkpoint produces `observed`
unless export verification was explicitly enabled, while snapshot or second
independent observation proves `verified`.

MCP initialize and tool results also carry
`_meta.nmem-edge.capability_passport`. The same bounded projection appears in
`/debug/sync` and the dashboard. It reports local-write safety, retrieval
completeness, session recovery, provider tools, remote convergence, Space
profile authority, and conflicts independently with `ready`, `degraded`,
`blocked`, `disabled`, or `unknown` status plus a bounded next safe action.
It is derived from readiness, store, synchronization, provider, profile-cache,
and conflict evidence; it is not a second health state.
Remote `verified` expires with the operator's 60-second convergence-evidence
freshness contract instead of surviving indefinitely on matching generations.

## Capture And Classification

`memory_add` does not require the model provider to accept content. When
`unit_type` is omitted, the local transaction stores the Memory with the valid
fallback type `context`, creates a durable classification job, and returns
`classification.status=pending`. The outbox sends the same explicit fallback
so the remote service cannot independently classify the same capture to a
different type.

The background enrichment worker uses a leased, restart-recoverable job. It
publishes a sourced `suggested_unit_type` and classification generation through
`memory_search` and `get_memory_by_id`; transient provider failures leave a
bounded error class and retry time, while malformed output becomes a terminal
`failed` enrichment without invalidating the Memory. Duplicate and evolution
suggestions may reference only the bounded same-Space BM25 candidates included
with the model request. Their object digests are rechecked before publication.
Suggestions never merge memories, create relationships, or edit the captured
content or final type. Confirm the type through the existing
`memory_update(unit_type=...)` operation, which records the classification as
user-confirmed.

## Build And Test

```bash
cargo fmt -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets --locked
```

This repository owns the crate, the `nmem-edge.service` unit, and this
runbook. Host-specific operator tooling - the service installer and the
acceptance harness that drives temporary state, ports 14243/14244, and the
MCP client - lives in the deploying repository under `scripts/`. Run those
scripts from that checkout, which vendors this repository as a submodule.

```text
[ de deploying repository ]
        |
        +-- scripts/install_nmem_edge_service.sh   -> installs unit + binary
        +-- scripts/test_nmem_edge_acceptance.sh   -> drives this crate
        |
        +-- <submodule checkout>  (this repository)
                |
                +-- Cargo.toml, src/, tests/
                +-- nmem-edge.service
                +-- README.md (this runbook)
```

The acceptance suite uses temporary state and ports 14243 and 14244. It
refuses to run if either port is already occupied.

## Adapting To A New Owner Contract

The gateway's current `tools/list` contract is pinned in
`tests/fixtures/tools-list-0.10.137.json`; the legacy full owner and local
fixtures remain under `tests/fixtures/` for replica and replay regression tests.
When the owner publishes a new version,
regenerate the pinned snapshot from the owner itself instead of editing it by
hand:

```bash
NMEM_EDGE_OWNER_MCP_URL=http://100.64.0.10:14242/mcp/ \
NMEM_EDGE_OWNER_API_KEY_FILE=/run/secrets/nmem-owner-api-key \
  scripts/check-owner-contract.py --fixture tests/fixtures/tools-list-0.10.137.json
```

The probe performs `initialize` + `tools/list`, compares every tool
(name, description, schemas, annotations) against the pinned fixture, and
prints a bounded summary:

```text
[owner tools/list] --> [pinned fixture]
         |                    |
         +------ compare -----+
                    |
        +-----------+-----------+
        |           |           |
   [added N]   [removed N]  [changed N]
        +-- unchanged: N --+
```

Exit `0` means the pinned snapshot is exact; exit `2` means drift that needs an
adaptation change; exit `1` is a probe or input failure. Use `--write PATH` to
emit a normalized snapshot governed by `--fixture`, and `--fixture PATH` to
compare against a specific pinned version.

Adaptation order: regenerate the snapshot, diff it, update the local tool
semantics and README table for any behavior change, then let the contract and
tool-semantics tests prove the result. The snapshot writer is byte-stable -
sorted tools, sorted keys, literal Unicode, no trailing newline - so a
regenerated baseline that matches the repository produces no diff.

Current baseline, verified against the live owner on 2026-12-01: owner version
`0.10.116`, 75 tools, and the regenerated snapshot is byte-identical to the
pinned fixture.

## Configuration

Configuration is read from environment variables. The systemd unit loads
`/etc/nmem-edge/nmem-edge.env`, which must be mode `0600`. Nothing
deployment-specific - tailnet address, tunnel hostname, identity, or
credential - is committed to this repository: every such value enters through
that environment file or the process environment.

Examples in this document use documentation ranges only:

| Value kind | Placeholder |
| --- | --- |
| Tailscale CGNAT address | `100.64.0.10` (inside `100.64.0.0/10`) |
| IPv6 listener | `2001:db8::54` (inside `2001:db8::/32`) |
| Remote identity | `REMOTE_ID` |

| Variable                                 | Default              | Meaning                                                                                                                                                                       |
| ---------------------------------------- | -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NMEM_EDGE_LISTEN`                       | `127.0.0.1:14243`    | Backward-compatible single HTTP listen address, used by the shadow service. Mutually exclusive with the address-list settings.                                                |
| `NMEM_EDGE_LISTEN_ADDRESSES`             | unset                | Space- or comma-separated bare IP literals. Production inherits the former shim list: `127.0.0.1`, the `docker0` address, and the `eth0` IPv6 address.                        |
| `NMEM_EDGE_LISTEN_PORT`                  | `14243`              | Shared port for `NMEM_EDGE_LISTEN_ADDRESSES`; production requires `14242`.                                                                                                    |
| `NMEM_EDGE_STATE_ROOT`                   | `/var/lib/nmem-edge` | Directory containing the SQLite store                                                                                                                                         |
| `NMEM_EDGE_MAX_REQUEST_BYTES`            | `1048576`            | Maximum MCP request body                                                                                                                                                      |
| `NMEM_EDGE_REQUEST_TIMEOUT_SECONDS`      | `30`                 | Tool call deadline                                                                                                                                                            |
| `NMEM_EDGE_SESSION_TTL_SECONDS`          | `86400`              | Resident session inactivity limit; initialized durable capsules remain recoverable after idle eviction                                                                        |
| `NMEM_EDGE_MAX_SESSIONS`                 | `256`                | Separate upper bounds for resident sessions and retained durable capsules                                                                                                     |
| `NMEM_EDGE_LOOPBACK_PRINCIPAL`           | `nmem-edge-local`    | Loopback principal                                                                                                                                                            |
| `NMEM_EDGE_LOOPBACK_SPACE`               | `default`            | Loopback Space                                                                                                                                                                |
| `NMEM_EDGE_LOOPBACK_AGENT_ID`            | `nmem-edge`          | Loopback agent identity                                                                                                                                                       |
| `NMEM_EDGE_LOOPBACK_SOURCE_APP`          | `local`              | Loopback source application                                                                                                                                                   |
| `NMEM_EDGE_DOWNSTREAM_CREDENTIAL_FILE`   | unset                | Required for wildcard listeners; an explicit interface-address list retains the former local shim trust boundary                                                              |
| `NMEM_EDGE_PROVIDER_ENDPOINT`            | unset                | HTTPS OpenAI-compatible provider endpoint                                                                                                                                     |
| `NMEM_EDGE_PROVIDER_MODEL`               | unset                | Provider model                                                                                                                                                                |
| `NMEM_EDGE_PROVIDER_CREDENTIAL_FILE`     | unset                | Owner-only provider credential file                                                                                                                                           |
| `NMEM_EDGE_PROVIDER_ALLOWED_HOSTS`       | unset                | Comma-separated provider host allowlist                                                                                                                                       |
| `NMEM_EDGE_PRODUCTION_OWNER`             | `false`              | Authorizes only the audited production endpoint                                                                                                                               |
| `NMEM_EDGE_REMOTE_WRITES_ENABLED`        | `false`              | Remote-write authority switch; enables direct owner writes and gateway local-write fallback with outbox replay                                                                  |
| `NMEM_EDGE_REMOTE_IDENTITY`              | unset                | Expected logical remote identity                                                                                                                                              |
| `NMEM_EDGE_REMOTE_TAILSCALE_URL`         | unset                | Tailscale MCP endpoint; HTTPS or a `100.64.0.0/10` HTTP address                                                                                                               |
| `NMEM_EDGE_REMOTE_CLOUDFLARE_URL`        | unset                | Cloudflare Tunnel HTTPS MCP endpoint                                                                                                                                          |
| `NMEM_EDGE_REMOTE_CREDENTIAL_FILE`       | unset                | Owner-only upstream API key file                                                                                                                                              |
| `NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS` | `86400`              | Full fallback interval. One day (`86400`) is the floor: the installer and the gateway raise any lower value to it. Attempt time persists before network I/O, including failures. Incremental read-repair proceeds independently. |
| `NMEM_EDGE_EFFECT_EXPORT_VERIFICATION`   | `false`              | When true, confirm pushed effects by re-downloading the remote snapshot twice; when false (gateway/cache default) confirm from the remote acknowledgement plus its checkpoint |
| `NMEM_EDGE_STARTUP_VERIFY`               | `deferred`           | Integrity verification policy at startup. `PRAGMA integrity_check` is a full-database scan; on a slow volume it used to delay every start by up to an hour. `sync` blocks startup (CLI/tests), `deferred` serves first and verifies in a background task, `off` skips it (`nmem-edge verify-store` stays available).                                            |
| `NMEM_EDGE_SYNC_BATCH_SIZE`              | `16`                 | Maximum outbox rows admitted to one snapshot epoch                                                                                                                            |
| `NMEM_EDGE_SYNC_MAX_IN_FLIGHT`           | `4`                  | Maximum independent remote effects in flight                                                                                                                                  |

Principal and Space remain fixed for the lifetime of every session. A
loopback session may bind its `agent_id` and `source_app` independently on the
first tool call that supplies each hint; later changes are rejected. The
configured loopback values are defaults for clients that omit those hints.
Bearer-authenticated sessions remain fully bound to their credential entry.

After `notifications/initialized`, the negotiated protocol and bound context
are stored as a bounded, secret-free capsule in the main SQLite database. A
process restart can recover the same downstream session ID, but every request
still reauthenticates the principal and revalidates its Space grant and
protocol version. Incomplete handshakes and explicitly deleted sessions leave
no recoverable capsule.

Idle initialized sessions also leave the resident registry after the configured
TTL when a durable store is present. Eviction retains their capsules and uses
the same recovery and authorization path as a restart. New handshakes can then
use the released capacity; sessions active within the TTL still enforce the
capacity limit. The bounded capsule store retains the most recently persisted
sessions, so a capsule displaced by newer handshakes requires a new session.
An in-memory-only registry retains initialized sessions until explicit deletion
because it has no recovery store.

All four provider settings must be present together. Secrets are accepted
only through owner-only files, never direct environment values. Production
ownership requires `127.0.0.1:14242`, an activation attestation, and an
explicit target confirmation, but it is no longer required to serve the local
endpoint or to write upstream: the gateway/cache role serves `127.0.0.1:14242`
and pushes its local writes under the configured remote identity. Remote writes
require both remote URLs, the credential file, and the established remote
identity; missing fields fail startup before the listener binds.

Each explicitly listed interface address is a shim-compatible local ingress and
uses the configured deployment principal when no downstream credential file is
set. A wildcard listener requires the same bearer authentication for MCP,
`/healthz`, `/readyz`, `/metrics`, and all `/debug/*` routes. Do not replace
the explicit `lo`/`docker0`/`eth0` bindings with `0.0.0.0` or `[::]`.

## State And Permissions

The systemd account is `nmem-edge`. Expected paths are:

| Path                                     | Mode   | Purpose                                       |
| ---------------------------------------- | -----: | --------------------------------------------- |
| `/var/lib/nmem-edge/state/`              | `0700` | Active state root                             |
| `/var/lib/nmem-edge/state/store.sqlite3` | `0600` | Canonical database                            |
| `/var/lib/nmem-edge/state/store.lock`    | `0600` | Exclusive process lock                        |
| `/var/lib/nmem-edge/import/`             | `0700` | Operator-staged imports                       |
| `/etc/nmem-edge/nmem-edge.env`           | `0600` | Non-secret settings and credential paths      |
| `/etc/nmem-edge/remote-api-key`          | `0600` | Synchronization API key, owned by `nmem-edge` |
| Credential files                         | `0600` | Downstream or provider credentials            |

SQLite uses WAL, `synchronous=FULL`, immediate mutation transactions, and a
process generation fence. Do not copy a live database with `cp`; use the
`backup` command.

## Health And Readiness

```bash
curl --noproxy '*' -fsS http://127.0.0.1:14243/healthz | jq
curl --noproxy '*' -sS http://127.0.0.1:14243/readyz | jq
curl --noproxy '*' -fsS http://127.0.0.1:14243/metrics
curl --noproxy '*' -fsS http://127.0.0.1:14243/debug/sync | jq
```

The local dashboard is available at
`http://127.0.0.1:14243/debug/sync/ui`. It exposes only bounded operational
state: phase, backlog, trigger, current export state, cumulative export outcomes,
event stream, repair deadline, independent push and pull compatibility, bounded
contract fingerprint, transport, resource use, capability passport, and recent
epoch summaries. It also shows the authenticated principal's 24 most recent
mutation clocks.
It never renders memory content, Space IDs, credentials, or raw object
identifiers.

Query one operation without scanning the dashboard:

```bash
curl --noproxy '*' -fsS \
  http://127.0.0.1:14243/debug/operations/operation_0123456789abcdef | jq
```

Unknown operations and operations outside the authenticated principal's Space
grants both return HTTP 404. The projection is derived from the operation,
receipt, event, outbox, attempt, and conflict records; it is not a second
mutable status table.

`/healthz` is process liveness and remains HTTP 200 while dependencies are
degraded. `/readyz` reports:

- local handler, session registry, store, and replica initialization state;
- store generation and index lag;
- provider configuration state;
- synchronization lag, conflict count, and remote-write state;
- each transport state independently.

Synchronization is notification-first. A committed local outbox row, a valid
remote event, event-stream reconnect, startup recovery, or the configured
anti-entropy deadline can start an epoch. Only recognized mutation events
advance dirtiness; generic JSON, heartbeats, malformed frames, and oversized
frames are rejected. Event-driven full pulls are coalesced behind a five-minute
floor. A verified local push suppresses its own event echo for 30 seconds and
brings the next completeness repair forward to five minutes, so concurrent
remote work remains bounded rather than discarded. Event payloads are never
persisted or rendered.

Every upstream session records the advisory server version and a live
`tools/list` compatibility report. Additive tools remain compatible. A missing
or changed required mutation schema or safety annotation blocks push while
local reads and writes continue and the outbox remains durable. Export format or
coverage drift blocks pull and verification-dependent push. Blocked contracts
are rechecked after five minutes or a new session; two transports with different
required fingerprints are treated as split brain.

In owner-first gateway mode, `/readyz`, transport metrics, and the capability
passport use completed foreground session checks and tool requests. Each path
reports `healthy` after a response, `down` after unavailability or timeout, and
`degraded` after an authentication or protocol failure. Domain tool errors still
prove connectivity. An unobserved path or an observation older than five minutes
reports `unknown`. Status reads never dial the owner or mark an untested path
healthy. Background backup refresh retains its separate status in `/debug/sync`.
Gateway readiness reports synchronization `enabled=true` when the outbox worker
is attached and `lag_generations=null`; legacy convergence generations do not
measure ostore delta freshness. The `nmem_edge_remote_convergence_applicable`
metric is zero and the store synchronization lag gauge has no sample in that
mode.

Outside gateway mode, both transports report `disabled` while remote writes are
disabled. Once the worker is authorized they independently report `healthy`,
`degraded`, or `down`. A failed path is bypassed without reusing its MCP session
on the alternate path. Transport unavailability or compatibility degradation
alone does not make an initialized local replica unusable. Store failure or a
missing bootstrap snapshot returns HTTP 503 with a bounded reason.

## Metrics-First Optimization

Do not choose a performance threshold before representative samples exist.
The operating loop is:

```text
instrument -> scrape continuously -> establish revision/workload baseline
           -> detect a changed distribution -> locate the slow phase
           -> test one bounded hypothesis -> compare equivalent windows
           -> keep or revert -> repeat
```

Prometheus can scrape the loopback endpoint through a host-local collector:

```yaml
scrape_configs:
  - job_name: nmem-edge
    scrape_interval: 15s
    static_configs:
      - targets: ["127.0.0.1:14243"]
```

Retain the build revision and deployment interval with every observation.
Before changing code, capture request mix, object count, outbox depth,
concurrency, and the observation window. A latency claim without those
dimensions is only a hypothesis.

Useful PromQL:

```promql
# Request volume and outcomes by tool.
sum by (tool, outcome) (rate(nmem_edge_mcp_tool_calls_total[5m]))
nmem_edge_mcp_tool_in_flight

# Tool p50, p95, and p99.
histogram_quantile(
  0.95,
  sum by (tool, le) (rate(nmem_edge_mcp_tool_duration_seconds_bucket[5m]))
)

# Internal phase p95: search query, object hydration, or durable commit.
histogram_quantile(
  0.95,
  sum by (phase, le) (rate(nmem_edge_store_phase_duration_seconds_bucket[5m]))
)

# Backlog and freshness signals.
nmem_edge_store_outbox_pending
nmem_edge_store_outbox_oldest_age_seconds
nmem_edge_store_sync_lag_generations
nmem_edge_store_index_lag_generations
nmem_edge_store_index_missing_objects
nmem_edge_store_index_stale_entries
nmem_edge_store_integrity_verified
nmem_edge_store_unresolved_conflicts

# Local availability and readiness.
nmem_edge_endpoint_available
nmem_edge_store_available
nmem_edge_transport_state
nmem_edge_process_resident_memory_bytes
nmem_edge_process_peak_resident_memory_bytes
nmem_edge_sync_phase
nmem_edge_sync_epochs_total
nmem_edge_sync_stage_duration_seconds
nmem_edge_sync_stage_transitions_total
nmem_edge_sync_batch_items
nmem_edge_sync_triggers_total
nmem_edge_sync_next_repair_timestamp_seconds
nmem_edge_sync_export_state
nmem_edge_sync_export_attempts_total
nmem_edge_sync_event_stream_state
nmem_edge_sync_events_total
nmem_edge_sync_event_stream_transitions_total
nmem_edge_sync_compatibility_state
nmem_edge_sync_compatibility_checks_total
nmem_edge_sync_direction_state
nmem_edge_sync_exports_total
nmem_edge_sync_remote_effects_total
nmem_edge_sync_export_bytes
nmem_edge_sync_snapshot_objects
nmem_edge_sync_parse_duration_seconds
nmem_edge_sync_progress_timestamp_seconds
nmem_edge_store_database_bytes
nmem_edge_sync_retained_records
nmem_edge_mcp_sessions_active
nmem_edge_mcp_session_errors_total
nmem_edge_mcp_session_removals_total
nmem_edge_session_capsule_operations_total
```

Distinguish HTTP 429 with session error `capacity` from a missing session
(`not_found`) and authorization failures. Removal cause `initialized_idle`
counts resident evictions with recoverable capsules; `uninitialized_ttl`
counts abandoned handshakes, and `explicit_delete` counts client termination.
The capsule restore outcomes show whether an evicted session recovered.

Start with dashboards and recorded baselines. Correctness conditions such as
`nmem_edge_endpoint_available{endpoint="healthz"} == 0`,
`nmem_edge_store_available == 0`, or a growing unresolved-conflict count may
page immediately. Performance alerts should be added only after enough samples
establish normal distributions for each high-volume tool. Compare a candidate
revision against the same request mix and data generation; do not turn a
one-off maximum or a synthetic microbenchmark into a rollout gate.

The metric label domains are fixed:

- `tool`: the 63 pinned manifest names;
- `outcome`: `success`, `error`, `timeout`, or `cancelled`;
- store `phase`: `memory_search`, `read_object`, or `local_commit`;
- sync `phase`: the fixed pipeline phase enum;
- `execution_source`: currently `local`;
- `fallback_mode`: currently `none`;
- transport and reconciliation states: fixed enums.

Metrics never include Space IDs, object IDs, request IDs, content, credentials,
or raw error text. Search projection updates share the canonical transaction;
the index generation advances with the store only while no active memory is
missing from the projection and no stale entry remains. Integrity is verified
at startup and by the explicit verifier, then invalidated if a corruption
error is observed.

## Post-Upgrade Monitoring And Validation

For the first 30 minutes after an authorized upgrade, the operator owns the
validation window. Keep `/readyz`, `/debug/sync`, and the synchronization panel
open while querying these bounded signals:

```promql
nmem_edge_sync_export_state
nmem_edge_sync_export_attempts_total
nmem_edge_sync_triggers_total
nmem_edge_sync_event_stream_state
nmem_edge_sync_compatibility_state
nmem_edge_sync_direction_state
nmem_edge_store_outbox_pending
nmem_edge_store_unresolved_conflicts
```

Healthy behavior is local readiness remaining true, a connected event stream on
at least one path, `compatible` or `additive` contract state, `push` and `pull`
compatible, no idle export before the repair deadline, and prompt backlog
convergence after a local commit. Search the journal for `event stream error`,
`compatibility is blocked`, `split brain`, `synchronization error`, and worker
exit messages. Repeated export failures, a growing outbox, split brain, or a
worker-triggered service restart blocks rollout. Preserve the edge store and use
the documented rollback gate; never delete pending work to clear an alarm.

## Bootstrap And Migration

Stage source material under an owner-only directory. Initial bootstrap:

```bash
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  /usr/local/bin/nmem-edge bootstrap \
  --archive /var/lib/nmem-edge/import/export.zip \
  --remote-identity REMOTE_ID
```

Import the Python durable spool while the Python service still owns traffic:

```bash
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  /usr/local/bin/nmem-edge import-python-spool \
  --source /var/lib/nmem-edge/import/python-spool.sqlite3 \
  --pass initial \
  --remote-identity REMOTE_ID
```

The final pass is allowed only after the production traffic fence and a
coherent source backup. Record its source identity digest, high-water mark,
and row-state digest for any later activation command.

Install or refresh the shadow service without touching port 14242:

```bash
sudo scripts/install_nmem_edge_service.sh
systemctl status nmem-edge.service --no-pager
```

## Backup And Restore

The CLI must acquire the exclusive store lock, so stop the shadow service
before creating a consistent backup:

```bash
sudo install -d -m 0700 -o nmem-edge -g nmem-edge /var/lib/nmem-edge/backups
sudo systemctl stop nmem-edge.service
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  /usr/local/bin/nmem-edge backup \
  --destination /var/lib/nmem-edge/backups/store-YYYYMMDD-HHMMSS.sqlite3
sudo systemctl start nmem-edge.service
```

Verify the backup through an isolated state root rather than accidentally
checking the active database:

```bash
verify_root=$(sudo -u nmem-edge mktemp -d /var/lib/nmem-edge/verify.XXXXXX)
sudo -u nmem-edge install -m 0600 \
  /var/lib/nmem-edge/backups/store-YYYYMMDD-HHMMSS.sqlite3 \
  "${verify_root}/store.sqlite3"
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT="${verify_root}" \
  /usr/local/bin/nmem-edge verify-store
sudo rm -rf -- "${verify_root}"
```

To restore, stop the shadow service, retain the current database as evidence,
verify the selected backup with `nmem-edge verify-store` under an isolated
temporary state root, install it as `store.sqlite3` with mode `0600`, and then
start the service. Never overwrite a running store or remove the previous
copy until digest, readiness, and representative reads agree.

## Shadow, Cutover, And Rollback

Run sanitized read-only comparison with:

```bash
/usr/local/bin/nmem-edge shadow-replay \
  --transcript /path/to/sanitized.jsonl \
  --production-url http://127.0.0.1:14242/mcp/ \
  --shadow-url http://127.0.0.1:14243/mcp/ \
  --report /path/to/shadow-report.json
```

Shadow comparison and performance metrics are evidence, not cutover
authority. Do not activate port 14242 or remote writes without a separate
user-approved operation and all target-bound installer arguments.

For an existing production owner, enable dual-path synchronization without
re-running the original spool activation. Set `NMEM_EDGE_REMOTE_CLOUDFLARE_URL`
to the full HTTPS MCP URL, including `/mcp/`. The installer persists the URL
in the service environment file.

```bash
sudo scripts/install_nmem_edge_service.sh \
  --enable-remote-writes \
  --confirm-target nmem-edge@127.0.0.1:14242 \
  --confirm-remote-identity REMOTE_ID \
  --remote-tailscale-url http://100.64.0.10:14242/mcp/ \
  --remote-cloudflare-url "${NMEM_EDGE_REMOTE_CLOUDFLARE_URL:?set the Cloudflare MCP URL}" \
  --remote-credential-file /etc/nmem-mcp-session-proxy/api-key
```

The installer copies the key to the `nmem-edge` credential path, upgrades only
the already established remote identity, preserves pending outbox rows, and
atomically restores the prior binary, unit, configuration, and credential if
publication fails.

Before edge-owned production writes, rollback to Python is:

```bash
sudo scripts/install_nmem_edge_service.sh \
  --rollback-to-python \
  --rollback-phase pre-write \
  --confirm-target nmem-edge@127.0.0.1:14242
```

After edge-owned writes begin, rollback is blocked unless the store reports
zero pending or uncertain outbox work, zero unresolved conflicts, and
verified remote convergence.

## Conflict And Disaster Recovery

Conflict records and all base, local, and remote candidates are durable.
Never edit conflict rows directly. Resolution requires the expected conflict
generation, base digest, selected side, and a fresh complete snapshot from the
same remote identity. Conflict payloads and controls remain outside MCP and the
status dashboard.

The owner-only CLI must acquire the exclusive store lock, so stop the service
before review. List the bounded queue and inspect one generation:

```bash
sudo systemctl stop nmem-edge.service
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  /usr/local/bin/nmem-edge conflict-list --limit 16
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  /usr/local/bin/nmem-edge conflict-review --conflict-id CONFLICT_ID
```

`conflict-review` returns the immutable base/local/remote candidates and a
bounded family-aware semantic diff. The diff contains value digests and shape
counts, not raw values; the candidates remain private operator evidence.
Prepare a generation-bound proposal:

```bash
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  /usr/local/bin/nmem-edge conflict-preview \
  --conflict-id CONFLICT_ID \
  --choice local
```

The preview binds the conflict ID, generation, base digest, selected candidate
digest, and semantic-diff digest. Applying it requires both exact target and
preview confirmation plus the configured remote identity, endpoints, and
owner-only credential:

```bash
sudo -u nmem-edge env \
  NMEM_EDGE_STATE_ROOT=/var/lib/nmem-edge/state \
  NMEM_EDGE_REMOTE_IDENTITY=REMOTE_ID \
  NMEM_EDGE_REMOTE_TAILSCALE_URL=http://100.64.0.10:14242/mcp/ \
  NMEM_EDGE_REMOTE_CLOUDFLARE_URL="${NMEM_EDGE_REMOTE_CLOUDFLARE_URL:?set the Cloudflare MCP URL}" \
  NMEM_EDGE_REMOTE_CREDENTIAL_FILE=/etc/nmem-edge/remote-api-key \
  /usr/local/bin/nmem-edge conflict-apply \
  --preview-id PREVIEW_ID \
  --confirm-preview PREVIEW_ID \
  --target nmem-edge@127.0.0.1:14242 \
  --confirm-target nmem-edge@127.0.0.1:14242
```

Application downloads a new verified export, requires complete coverage of the
object family, and rechecks every preview binding in one immediate transaction.
Changed local or remote evidence expires the preview and preserves a successor
conflict generation. A successful or stale attempt writes an immutable audit
receipt; replaying the same preview after restart returns that receipt without
another remote export. A local choice remains `resolution_pending` until normal
synchronization verifies it remotely. Restart the service only after retaining
the review, preview, and receipt output in an owner-only operations record.

For corruption, failed migration, or disk loss:

1. Stop `nmem-edge.service` and preserve the state directory.
2. Record the installed revision and database digest.
3. Verify the newest SQLite backup independently.
4. Restore to an isolated state root and compare canonical digests.
5. Reinstall on port 14243 and validate health, readiness, metrics, and reads.
6. Keep the Python gateway on port 14242 until an explicit cutover decision.

Do not delete pending or uncertain operations, unresolved conflicts, or
tombstones that have not met their two-snapshot clearance condition.

## Scope And License

This repository owns the edge crate, the `nmem-edge.service` unit, the pinned
owner fixtures, and this runbook. It is the project's whole surface: host
operator scripts that install the unit or drive acceptance on a specific
machine live in the repository that vendors this one as a submodule.

Deployment values - tailnet address, tunnel hostname, remote identity, and
credentials - are never committed. They enter through the systemd environment
file or the process environment; examples in this runbook use documentation
ranges only.

Released under the MIT License; see `LICENSE`.
