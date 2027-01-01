# Operating Drift

## Provision a service

A device has independent read and write grants for named collections. Read access includes all visible document fields and available history within that collection. Use separate collections for data with different audiences. Use separate applications and database roles when tenants must be isolated. Protect credentials and local database files. An admin who can read a client file can read everything cached in it.

1. Provision a UTF-8 PostgreSQL database and a dedicated schema. Run `psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -1 -f src/schema.sql` as its owner. For automatic initialization, the service can apply the schema on startup under an advisory lock. Run with DRIFT_MIGRATE=0 after provisioning to skip DDL. Grant the runtime role schema usage, SELECT and INSERT on drift_events and USAGE on its identity sequence. Use a separate maintenance role for compaction.
2. Generate a different random token per device with `openssl rand -hex 32`. Store it on the client in a secret store. Compute the lowercase digest with `printf '%s' "$TOKEN" | openssl dgst -sha256 -r | cut -d' ' -f1`. Write a JSON array of device grants to a restricted configuration file. Use unique names and hashes. Set DRIFT_DEVICES to its absolute path. Unset DRIFT_TOKEN on the service.
3. Set DRIFT_APP, DATABASE_URL and optionally DRIFT_BIND. The listener defaults to 127.0.0.1:8080. Non-loopback binding requires a device registry. Serve only the WebSocket path externally via a TLS reverse proxy with upgrade support, connection and request limits, and an idle timeout above 45 seconds. Block direct network access to the plaintext listener. Use wss:// for remote SDK connections. The service requires verified PostgreSQL TLS off loopback. Set DRIFT_PG_CA to a PEM root certificate for a private CA. Use a hostname matching the server certificate.
4. Start the release binary. Probe /readyz and test one authorized write, a read-only client and a denied write before routing real traffic. Run the service under a supervisor that restarts on failure. Keep the SQLite directory private and encrypted at the OS level.

Example device file with placeholders to replace with real digests

```json
[
  { "name": "editor", "sha256": "<first digest>", "read": ["tasks", "notes"], "write": ["tasks", "notes"] },
  { "name": "viewer", "sha256": "<second digest>", "read": ["tasks"], "write": [] }
]
```

Both read and write arrays are required. Allow at least one readable collection. Writes must be a subset of reads. Use ["*"] only for a device authorized for every collection. A client may narrow the effective read set with the collections option. The server rejects a requested set that exceeds the grant. Writes outside the selected set enter local review. Use a different file per identity and selection. The scope checkpoint guards replication continuity. It cannot protect a local file from a different user who already has filesystem access.

The registry is loaded once at startup. To revoke access, replace the grant file and restart every instance, closing existing sessions. For planned rotation, stage a new grant, switch the client and retire the old grant. Use an app name of 1–64 letters, digits, underscores or hyphens.

## Monitor and recover

Keep /livez, /readyz and /metrics internal. Readiness includes a database round trip with a two-second deadline. Metrics report active sessions, completed exchanges and exchange failures. The service caps active sessions at 128 per process and the pool at 16 connections. Size database capacity across replicas. Monitor queue age and depth on clients, conflict counts, repeated reconnects, database locks, WAL growth, disk headroom and backup lag.

| Symptom | Action |
| --- | --- |
| offline | Local writes continue. Check endpoint, network, proxy, certificates and readiness. Reconnect uses jitter. |
| blocked with HTTP 401 | Check token and grants. Review the first batch with $drift.pending(). Correct the configuration and reopen the same file. |
| write_forbidden or dependency_rejected | Inspect $drift.rejected(). The SDK preserves the original edits for review while continuing unrelated writes. Review the current server state before issuing a replacement. |
| read_forbidden or scope_mismatch | Compare selected collections with grants. Preserve the old database and unsent work. Open a fresh file for a new selection. |
| history_mismatch or mutation_collision | Pause writes. Preserve the SQLite file and PostgreSQL history. Check the app, deployment, restore point and mutation identities. Reconcile against the authoritative ledger before resuming. Never manually advance a cursor. |
| invalid_request or unwritable feed | Check disk space, permissions, SDK version and queued payload limits. Preserve the queue and diagnose before reopening. |
| conflicts | Compare $drift.conflicts() with get(id). Resolve explicitly against the latest version. Verify acceptance before dismissing the rejected mutation. |
| increasing memory or long callbacks | Prefer get(id), reduce full snapshot subscriptions, measure worker mode and check storage latency. |

The cursor records a feed position. Zero pending means the current queue has drained. Check conflicts and rejections separately. Online confirms communication and can occur during catch-up. Use a per-write receipt for confirmation.

## Upgrades, retention and backup

Protocol v3 uses /v3/{app}. Pause writes, drain older queues where possible, close clients and back up both databases. Apply src/schema.sql, add explicit read grants to every registry entry and upgrade the service and SDKs together. Older clients require their existing service until cutover. Never point two versions at the same local file. A rollback requires a coordinated restore and reconciliation of subsequent changes.

If a device repeatedly disconnected after saving a string containing U+0000, upgrade every service instance before retrying. The service reads the stored JSON directly to identify deletions. Existing payloads and pending mutations can be replayed without a data migration for this fix. Confirm the affected mutation IDs and check that unrelated writes have drained.

For an unchanged scope, reuse the same file and PostgreSQL history. On first open, SQLite materializes the visible documents and creates local receipt and review tables. Allow disk space and migration time proportional to the local data. Confirmations are available for writes reconciled by v3. Old completed writes do not gain retroactive receipts. Audit existing documents for reserved fields before upgrading.

For a narrower or wider grant, create a new file and let it bootstrap. A v2 database contains the previous application's full history and cannot safely be handed to a restricted client. Revoking permissions prevents future reads after reconnect. It cannot erase data already downloaded. Control cached data separately with filesystem permissions, encryption and device lifecycle management.

Keep PostgreSQL point-in-time recovery and rehearse a restore to an isolated database. Back up SQLite after closing the client, including any WAL sidecars. A restored server can be behind offline devices. Preserve those files, compare committed changes with independent application records and recover missing server events before reconnecting. Never discard a local file with pending writes to clear a mismatch.

Use the [isolated restore drill](reliability.md#two-services-and-an-older-backup) to verify behavior when a device is ahead of its server.

Once retention and audit requirements permit, back up PostgreSQL and run the following as a maintenance role. This permanently removes obsolete payloads from at most 5,000 rows per invocation. Repeat until UPDATE 0. Measure the query on staging first.

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -v app="$DRIFT_APP" -f scripts/compact.sql
```

Compaction retains the latest accepted head per record, including tombstones. It preserves sequence numbers, mutation identities, fingerprints and device attribution. It cannot reclaim all history or erase backups. Both server and local receipts accumulate. Snapshot bootstrap reduces transferred history, but the server still searches the event log. Monitor database size and query latency. Monitor autovacuum and storage. Keep any required audit ledger separately.

## Development with Compose

Run `npm run dev` to provision a disposable local app named workspace. The script creates credentials only if absent. The database uses a persistent Docker volume and shares its Unix socket with the service. Only the service port is published, on loopback. Use `docker compose down` to stop the stack while preserving data. Keep .drift with the matching database volume. The development setup uses a database owner account and broad device grants. Use the least-privilege provisioning steps above for deployed services.

When a build network uses a private certificate authority, supply the trusted PEM bundle as a BuildKit secret. The build does not copy it into the runtime image.

```sh
node scripts/dev.mjs
docker build --secret id=ca_bundle,src=/path/to/trusted-bundle.pem -t drift-server .
docker compose up --no-build
```
