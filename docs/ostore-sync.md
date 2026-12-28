# ostore delta sync

The owner's daily full export (`/data/export/download`, ~18.6 MB) is the slow part of
synchronization: the owner runs a full graph scan, the tailnet link delivers 3.7–12 KB/s,
and one failed attempt consumes the rolling 24 h budget. The MCP handshake has a 15 s
ceiling that a multi-minute download cannot meet.

This lane replaces that steady-state path. The owner's backup tool publishes
record-level deltas into an object store; the edge pulls those, and the owner is never
contacted.

```text
owner (nmem)                         object store                       edge
  backup run                           delta/<ts>/records.jsonl.gz        ostore lane
  ├─ diff at record level   ────────▶  ├─ only changed records            ├─ list delta/
  ├─ atomic dir commit                 ├─ files/<rel> changed files       ├─ fetch pack (5–40 KB)
  └─ weekly base snapshot   ────────▶  └─ base/<ts>/nmem-export-<ts>.zip  ├─ Store::apply_delta
                                                                          └─ cursor in same commit
        webhook ─────────────────────────────────────────────────────────▶ POST /internal/ostore/notify
```

## What is on the wire

| object | size | cadence |
| --- | --- | --- |
| `delta/<ts>/records.jsonl.gz` | 5–40 KB (measured: 41 records in 37 KB; 4 records in 2 KB) | every backup run that sees a change |
| `delta/<ts>/files/<rel>` | a few KB (settings, skills, working memory) | when those files change |
| `delta/<ts>/meta.json` | < 1 KB | every run |
| `base/<ts>/nmem-export-<ts>.zip` | ~18.6 MB | weekly (chunk-deduplicated on upload) |

A quiet backup run publishes nothing at all (`NOOP`), so a quiet hour costs zero bytes
on both sides.

## Apply semantics

`Store::apply_delta` (see `src/store/delta.rs`) commits one batch in a single
`IMMEDIATE` transaction:

* node records upsert by deterministic edge id: `canonical_json`, digest, generation,
  Space, recorded_at and labels are replaced, and the FTS projection is refreshed. An
  unchanged digest is a no-op, so replaying a pack is harmless.
* relationship rows upsert by deterministic relationship id. `start_label`/`end_label`
  from the export give the endpoint object types; an endpoint this replica never
  imported is counted as *unresolved* rather than failing the batch.
* deletions insert a tombstone (every query path already filters tombstones), drop the
  row's edges and its search projection. A record that reappears later resurrects by
  removing its tombstone.
* the cursor is written **in the same transaction**, so a crash replays at most one
  pack, and replay is idempotent.
* an edge with a pending or claimed outbox mutation is three-way merged against
  `sync_bases` before a remote update or tombstone may touch it. Divergent local
  content is retained and recorded as a durable conflict; remote-only changes to
  unrelated records still apply. Applied records advance `sync_bases` to the
  owner snapshot, and deferred records are counted in `DeltaOutcome.deferred`.

This is deliberately not the archive importer: that path is `INSERT OR IGNORE`, correct
for whole snapshots and silently wrong for deltas.

## Bootstrap and repair

The lane keeps two metadata keys: `ostore_cursor` (last applied snapshot) and
`ostore_base` (last base it bootstrapped from).

| situation | action |
| --- | --- |
| no cursor yet | import the newest `base/<ts>` (verified against `meta.json` `zip_sha256`), set both keys, then apply newer deltas |
| cursor older than the newest base | same: the base supersedes the deltas before it |
| cursor current | apply only deltas newer than the cursor |
| `unresolved > 0` | logged in `/debug/ostore`; the next base (weekly) repairs the gap |

Because the base is the same portable export the old path used, the import code is
unchanged — only the trigger and the volume are different.

## Configuration

| variable | default | meaning |
| --- | --- | --- |
| `NMEM_EDGE_OSTORE_URL` | unset (lane disabled) | `https://…/ostore`; `http://127.0.0.1` is allowed for a tunnel, anything else must be TLS |
| `NMEM_EDGE_OSTORE_PREFIX` | `nmem/v3` | snapshot prefix written by the owner's backup |
| `NMEM_EDGE_OSTORE_CREDENTIAL_FILE` | — | bearer token, **mode 0600** (a looser file is refused) |
| `NMEM_EDGE_OSTORE_TOKEN` | — | inline alternative to the credential file |
| `NMEM_EDGE_OSTORE_POLL_SECONDS` | `300` | fallback cadence when no notification arrives (floor 15 s) |
| `NMEM_EDGE_OSTORE_TIMEOUT_SECONDS` | `60` | per-request timeout |
| `NMEM_EDGE_OSTORE_NOTIFY_TOKEN_FILE` | — | enables `POST /internal/ostore/notify` (0600) |
| `NMEM_EDGE_REMOTE_IDENTITY` | required with the lane | the same identity the archive import uses, so aliases line up |

When the lane is configured and `NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS` is *not* set,
the full-export fallback is pushed out to 30 days: the lane bootstraps from the owner's
own base snapshots, so the owner no longer needs a daily full scan.

The token should be scoped: `perm: ro`, `prefixes: ["nmem"]`. `nmem-edge doctor`-style
checks live in the operator runbook; the lane itself refuses plaintext remotes and
world-readable credential files.

## Notification

`POST /internal/ostore/notify` with `Authorization: Bearer <notify token>` answers
`202` and wakes the lane immediately; it is `404` when no notify token is configured and
`401` on a mismatch (constant-time compare). Polling remains the fallback, so a lost
notification only costs latency.

The owner side hooks this into its backup run after a successful commit (curl one-liner
or ostore webhook). Example:

```bash
curl -fsS -X POST http://100.82.237.65:14242/internal/ostore/notify \
  -H "Authorization: Bearer $NMEM_EDGE_OSTORE_NOTIFY_TOKEN"
```

## Observability

```bash
curl -s http://127.0.0.1:14242/debug/ostore | jq
```

```json
{
  "enabled": true,
  "prefix": "nmem/v3",
  "cursor": "20261205-231428",
  "base": "20261205-221907",
  "packs_applied": 8,
  "objects": 14312,
  "last_apply_unix_ms": 1764932123456,
  "last_error": null,
  "last_outcome": "bootstrap=- packs=1 +28/~0/-0 unresolved=0",
  "notifications": 2,
  "bytes_fetched": 39286
}
```

A one-shot pull is available for operators and for validating a deployment before the
first notification arrives:

```bash
sudo -u nmem-edge env $(cat /etc/nmem-edge/nmem-edge.env | xargs) \
  /usr/local/bin/nmem-edge ostore-sync
```

## Failure modes

| symptom | meaning |
| --- | --- |
| `last_error: "ostore returned 401"` | token expired or scoped to another prefix |
| `last_error: "… must be https://"` | URL typo; plaintext is refused on purpose |
| `unresolved > 0` | an edge references a record this replica never imported; the weekly base repairs it |
| `packs_applied` stops growing, `cursor` stale | the owner's backup stopped (check its `NOOP/SKIP_UNCHANGED` log) or the notify token is wrong |
| `objects` drops sharply | tombstone application; check for a `nodes/…` family that arrived without its parents |
