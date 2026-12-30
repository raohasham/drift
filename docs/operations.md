# Operating Drift

## Provision a service

Run one application per trust boundary. Every enrolled device can read all accepted records and history in that application. A collection grant controls writes only. Separate stores or customers that must not see one another need separate app deployments and database privileges. Keep credentials out of source control, logs, client bundles and browser storage.

1. Provision a UTF-8 PostgreSQL database and a dedicated schema. Run `psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -1 -f src/schema.sql` as its owner. For automatic initialization, the service can apply the schema on startup under an advisory lock. Run with DRIFT_MIGRATE=0 after provisioning to skip DDL. Grant the runtime role schema usage, SELECT and INSERT on drift_events and USAGE on its identity sequence. Use a separate maintenance role for compaction.
2. Generate a different random token per device with `openssl rand -hex 32`. Store it on the terminal in a secret store. Compute the lowercase digest with `printf '%s' "$TOKEN" | openssl dgst -sha256 -r | cut -d' ' -f1`. Write a JSON array of device grants to a restricted configuration file. Use unique names and hashes. Set DRIFT_DEVICES to its absolute path. Unset DRIFT_TOKEN on the service.
3. Set DRIFT_APP, DATABASE_URL and optionally DRIFT_BIND. The listener defaults to 127.0.0.1:8080. Non-loopback binding requires a device registry. Serve only the WebSocket path externally via a TLS reverse proxy with upgrade support, connection and request limits, and an idle timeout above 45 seconds. Block direct network access to the plaintext listener. Use wss:// for remote SDK connections. The service requires verified PostgreSQL TLS off loopback. Set DRIFT_PG_CA to a PEM root certificate for a private CA. Use a hostname matching the server certificate.
4. Start the release binary. Probe /readyz and test one authorized write, a read-only client and a denied write before routing real traffic. Run the service under a supervisor that restarts on failure. Keep the SQLite directory private and encrypted at the OS level.

Example device file with placeholders to replace with real digests

```json
[
  { "name": "terminal_1", "sha256": "<first digest>", "write": ["orders", "tables"] },
  { "name": "display_1", "sha256": "<second digest>", "write": [] }
]
```

Use ["*"] only for a device authorized for every collection. The registry is loaded once at startup. To revoke access, replace the grant file and restart every instance, closing existing sessions. For planned rotation, stage a new grant, switch the client and retire the old grant. Use an app name of 1–64 letters, digits, underscores or hyphens.

## Monitor and recover

Keep /livez, /readyz and /metrics internal. Readiness includes a database round trip with a two-second deadline. Metrics report active sessions, completed exchanges and exchange failures. The service caps active sessions at 128 per process and the pool at 16 connections. Size database capacity across replicas. Monitor queue age and depth on terminals, conflict counts, repeated reconnects, database locks, WAL growth, disk headroom and backup lag.

| Symptom | Action |
| --- | --- |
| offline | Local writes continue. Check endpoint, network, proxy, certificates and readiness. Reconnect uses jitter. |
| blocked with HTTP 401 or write_forbidden | Check token and grants. Review the first batch with $drift.pending(). Correct the configuration and reopen the same file. |
| history_mismatch or mutation_collision | Pause writes. Preserve the SQLite file and PostgreSQL history. Check the app, deployment, restore point and mutation identities. Reconcile against the authoritative ledger before resuming. Never manually advance a cursor. |
| invalid_request or unwritable feed | Check disk space, permissions, SDK version and queued payload limits. Preserve the queue and diagnose before reopening. |
| conflicts | Compare $drift.conflicts() with get(id). Resolve explicitly against the latest version. Verify acceptance before dismissing the rejected mutation. |
| increasing memory or long callbacks | Prefer get(id), reduce full snapshot subscriptions, measure worker mode and check storage latency. |

A cursor is a position, not a record count. Zero pending means the current local queue has drained. Check conflicts separately. The online state confirms communication and can occur during catch-up. Never use it as proof of a settled payment.

## Upgrades, retention and backup

Protocol v2 uses /v2/{app}. Pause writes, drain v1 queues where possible, close terminals and back up both databases. Apply the additive PostgreSQL schema, then upgrade all servers and SDKs together. Keep the same PostgreSQL history and terminal files. SQLite adds an anchor column on open. Test one terminal before resuming the fleet. Do not run a v1 reader after v2 starts writing redacted receipts. Rollback requires a coordinated restore and reconciliation of subsequent writes.

Keep PostgreSQL point-in-time recovery and rehearse a restore to an isolated database. Back up SQLite after closing the client, including any WAL sidecars. A restored server can be behind offline devices. Preserve those files, compare committed orders with the business ledger and recover missing server events before reconnecting. Never discard a local file with pending writes to clear a mismatch.

Once retention and audit requirements permit, back up PostgreSQL and run the following as a maintenance role. This permanently removes obsolete payloads from at most 5,000 rows per invocation. Repeat until UPDATE 0. Measure the query on staging first.

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -v app="$DRIFT_APP" -f scripts/compact.sql
```

Compaction retains the latest accepted head per record, including tombstones. It preserves sequence numbers, mutation identities, fingerprints and device attribution. It cannot reclaim all history or erase backups. Receipt count and initial replay time still grow with mutation count. Monitor autovacuum and storage. Keep any required audit ledger separately.
