# Storage and recovery

## Preserve local edits

Close every client using the file before maintenance. Preserve a copy of the original file and any WAL sidecars. Use a separate destination on a filesystem with sufficient space. From an installed SDK, run the following commands.

```sh
npx drift-local check device.sqlite
npx drift-local backup device.sqlite verified.sqlite
npx drift-local restore verified.sqlite recovered.sqlite
npx drift-local check recovered.sqlite
```

The CLI uses SQLite's backup API, checks structural integrity, validates mutation and receipt identities and compares the visible documents against committed heads and pending edits. It never overwrites the original. A backup can only recover work it contains. If validation fails, preserve the files for investigation and restore the most recent verified copy to a new path. Reopen with the original application, identity and permissions. Confirm pending mutation IDs before deleting anything. If no usable copy exists, a fresh bootstrap recovers only server state. SQLite repair cannot guarantee recovery of unsent work.

## Storage limits

Set `maxLocalBytes` on every connection to limit SQLite main database pages. For example, 268435456 limits the main file to 256 MiB at a 4 KiB page size. Allow separate headroom for the WAL, checkpoints, temporary files, backups and future migrations. A full database can reject new local writes or block feed application. The transaction rolls back. Free space or raise the limit and reopen the original file. Retain the ID of every successful local write.

Set `DRIFT_MAX_HISTORY_BYTES` consistently on all writers to check the PostgreSQL table, indexes and TOAST storage before accepting new batches. After the threshold, new appends receive `history_full`. Reads and duplicate-only retries remain available. Existing queues stay on disk. Add capacity and reopen blocked clients when ready. The threshold covers the entire relation. Concurrent applications and individual batches can overshoot it. Use filesystem or provider quotas for a hard upper bound.

Retaining receipts allows arbitrarily old clients to retry. The [compaction procedure](operations.md#upgrades-retention-and-backup) removes obsolete payloads while preserving this guarantee. Compaction does not automatically shrink allocated relation files. Monitor storage and provision capacity before the threshold is reached.

## Database failover

Configure a primary and physical standby with a tested promotion mechanism. Use a dedicated writable endpoint or a multi-host libpq connection string such as `host=primary.example,standby.example port=5432,5432 dbname=drift user=sync`. The service requires a writable connection. Readiness fails on a read-only database. Every instance uses one notification connection in addition to its pool. A lost subscription reconnects with backoff. Clients poll every ten seconds even if a hint is missed.

Fence the old primary, determine the last replayed WAL position and promote exactly one standby. Confirm readiness on each instance. Compare committed data with application records before reopening devices reporting history mismatches. An asynchronous replica may lack acknowledged transactions. Use synchronous replication where data loss is unacceptable.

`npm run test:failover` uses local PostgreSQL binaries on PATH, including initdb and pg_ctl, and requires a non-root account. It creates two temporary clusters accessible only through a private Unix socket directory. Two Rust processes exchange changes. The drill waits for WAL replay, stops the primary, queues a write, promotes the standby and verifies the write and history quota behavior. It exercises a controlled failover on one host. It cannot establish a production recovery time or the safety of an external cluster manager.

## Monitoring

Scrape the private /metrics route. [Prometheus alert rules](../ops/alerts.yml) cover notification failure, pool contention, connection pressure and repeated errors. Tune their thresholds for your workload. Also monitor database storage, backup verification age, WAL replay lag and client queue age. The service logs slow exchanges of at least 250 ms and failed exchanges as JSON with duration, byte count and success. These records exclude document contents and bearer tokens. Protect logs and metrics as operational data.
