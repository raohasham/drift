# Replication protocol v2

## Order and consistency

SQLite stores committed heads separately from a durable FIFO of pending writes. The last pending edit for a record overlays its committed value. Each edit carries a random mutation UUID and the UUID of the preceding visible version as its base. A null base creates a record. Deletes retain a versioned tombstone. The server rejects any further edits to a deleted ID, even with the deletion version as a base. Both base and data must be explicit. Missing data is invalid. Only an explicit null requests a deletion.

PostgreSQL serializes appends with one transaction advisory lock per app. Acquiring the lock before assigning sequence numbers prevents a lower sequence from becoming visible after a client has advanced. Use PostgreSQL's default READ COMMITTED isolation and the primary for all service connections. Sequence numbers can have gaps. They travel as decimal strings to preserve 64-bit precision.

The service fetches receipts and current heads for a batch in one query, evaluates dependent edits in order and inserts the results in one statement. A matching base wins. Stale edits and their dependent edits receive rejected receipts. Duplicate mutation IDs with the same serialized contents reuse the existing receipt. Reusing one with different contents aborts the request. Receipt hashes support replay after compaction. A batch can contain both accepted and rejected edits.

## Exchange

Connect to `/v2/{app}` with an Authorization bearer header. Keep one request in flight per socket. An idle client polls every ten seconds. A JSON null from the server signals a possible change and is never an acknowledgement. Hints are process-local. Polling catches changes from other service instances.

```json
{
  "cursor": "0",
  "anchor": null,
  "writes": [{
    "id": "71d67e66-2661-4518-8b63-f47c15fd094c",
    "mutation": "8e6a212d-28f9-4131-b20b-ac69fd6cbd8b",
    "collection": "orders",
    "base": null,
    "data": { "total": 250 }
  }]
}
```

Each response contains up to 64 ordered events, a more flag and a through sequence for submitted writes. Each event has seq, mutation, accepted and write fields. A null write denotes a rejected or compacted receipt. A non-null write with null data is a deletion. The client requests further pages without resubmitting while catching up to through. On network loss it retries from the durable cursor with the original UUIDs.

The SDK updates heads, consumes receipts, saves local conflicts and advances the cursor and its mutation anchor in a single SQLite transaction. It keeps rejected data locally. The server stores a fingerprint for new rejections and excludes their bodies from the feed. The anchor detects a missing or replaced checkpoint. It cannot prove the integrity of the whole history. A migrated v1 checkpoint has no anchor until a new page commits.

Transport limits are 32 writes per request, 512 KiB inbound on the service and 5 MiB inbound on the SDK. The SDK stops at 500,000 bytes of queued mutation bodies. Connection retries use randomized exponential backoff capped at 30 seconds. Invalid credentials, permission denials, mutation collisions and history mismatches require intervention.

## Change guide

| Change | Source | Invariant to exercise |
| --- | --- | --- |
| New wire fields | src/protocol.rs and src/protocol.ts | Older persisted mutations must still replay or have an explicit migration. |
| Conflict policy | src/repository.rs, src/lookup.sql and src/append.sql | Check dependent edits in the same batch and racing writers. |
| Local persistence | src/store.ts | Keep cursor, receipt consumption and durable projections in one transaction. |
| Transport | src/main.rs and src/replication.ts | A lost response must be safe to retry. |
| SDK method | src/index.ts, src/worker-client.ts and src/worker.ts | Exercise both execution modes and shutdown during work. |
| Permissions | src/auth.rs | Denied requests must leave both the local queue and server history intact. |


## Concurrency checks

The local compare-and-set reads the visible head and inserts its dependent mutation within BEGIN IMMEDIATE. Pending edits also have versions. A second caller using the previous version loses immediately. A shared stable UUID prevents two successful creations at the server even when the devices have never synchronized. Results are ordered by server commit, independent of terminal clock skew.

The SDK exposes two execution modes backed by the same store. Worker requests use a closed set of commands. Both sides validate messages, and the caller validates operation results. The TypeScript proxy maps dynamic collection properties to the caller's declared schema. Type declarations alone cannot validate arbitrary application documents.

Run the integration suite to exercise payment versus void, competing reservations, stale ticket edits, lock expiration and duplicate replay. Run the local suite for abrupt process death, reentrant subscription changes and simultaneous inventory saves. Cargo forbids unsafe Rust in the Drift crate. CI also rejects direct unwrap, expect, panic, todo and unimplemented calls through Clippy.
