# Drift

Drift is a local-first document store for Node.js 24+ terminals. Writes land in SQLite even when the network is down. A Rust service replicates them through PostgreSQL and pushes change notifications over WebSockets. Each app is one **shared read domain**. Give each terminal a separate token and choose the collections it can write.

[Operations and upgrades](docs/operations.md) · [Protocol and invariants](docs/protocol.md) · [Load test results](docs/performance.md)

## First write

Run `npm ci && npm run build`. Save this example as `example.mjs` in the checkout and run `node example.mjs`.

```js
import { drift } from "./dist/index.js";

const db = await drift.connect("my-app");
const stop = db.orders.subscribe(orders => console.table(orders));
const order = await db.orders.insert({ total: 250 });
console.log(await db.orders.get(order.id));
stop();
db.$drift.close();
```

Without DRIFT_URL the file stays local. An insert resolves after SQLite commits. Closing preserves unsent writes for the next open. The default file is my-app.sqlite in the current directory. Use one client per file and keep the file on durable local storage.

For another project, run `npm pack` here and install the resulting tarball there. The package includes TypeScript declarations. This checkout uses protocol v2. Upgrade the service and clients together.

## Connect two terminals

Use stable Rust, OpenSSL development libraries and an empty UTF-8 PostgreSQL database. Run the service from this checkout. The example uses a shared development token on loopback.

```sh
export DATABASE_URL=postgres://localhost/drift
export DRIFT_APP=my-app
export DRIFT_TOKEN="$(openssl rand -hex 32)"
export DRIFT_URL=ws://127.0.0.1:8080
cargo run --release --locked &
```

Use the same shell environment for the clients. Save this as `terminal.mjs` in the checkout. Run `node terminal.mjs one.sqlite &` and `node terminal.mjs two.sqlite`. Each terminal will see both orders. Stop the processes after testing.

```js
import { drift } from "./dist/index.js";

const db = await drift.connect("my-app", { file: process.argv[2] });
db.orders.subscribe(rows => console.table(rows));
await db.orders.insert({ total: 250 });
process.once("SIGINT", () => db.$drift.close());
```

## SDK

```ts
import { drift } from "@raohasham/drift";

type Schema = { orders: { total: number; table: string } };
const db = await drift.connectWorker<Schema>("my-app", { file: "pos.sqlite" });
const order = await db.orders.insert({ total: 250, table: "A7" });
await db.orders.replace(order.id, { total: 300, table: "A7" });
console.log(await db.$drift.status());
await db.$drift.close();
```

| Operation | Behavior |
| --- | --- |
| insert, replace, delete | Queue a new record, full replacement or tombstone. Drift manages UUIDs. |
| create(id, data) | Claim a stable UUIDv4. A locally known ID, including a tombstone, is never reused. |
| read(id) | Return a row and its current version together, or undefined if absent. |
| compareAndSet(id, version, data) | Replace the version that was displayed. Use null to delete. Reject stale local versions before enqueueing. |
| get, all | Read the current local snapshot. Prefer get(id) for a single record. |
| subscribe(listener) | Receive the initial snapshot and subsequent full snapshots. Call the returned function to unsubscribe. |
| $drift.status() | Read the connection state, error, feed cursor, pending count and conflict count. |
| $drift.pending() | Inspect the next outbound batch without removing writes. |
| $drift.conflicts(), $drift.dismiss(mutation) | Inspect rejected local edits and remove reviewed entries. |
| $drift.close() | Release the file and stop replication. Unsent writes stay on disk. |

Use `connectWorker` for latency-sensitive applications. It runs SQLite and replication on a dedicated worker. Its controls return promises, and the first subscription callback arrives asynchronously. Await close before reopening the file. Each worker consumes additional memory. The default `connect` uses synchronous SQLite on the calling thread, synchronous controls and immediate subscriptions. For this mode, `const stop = monitor(db)` with the exported `monitor` renders queue history and state on a terminal. Call stop before closing.

Use plain JSON objects without a top-level id. Use integer minor units for money. The SDK limits each encoded mutation to 60,000 bytes, nesting to 32 levels and numeric magnitudes to the safe integer range. Use 1–64 ASCII letters, digits or underscores for collection names and avoid the reserved name then.

## Prevent stale edits

When displaying a record for editing, keep the version returned with it. If another edit has reached the same SQLite file, compareAndSet rejects the stale save without adding it to the queue. Refresh the record and ask the operator to reconcile the change. A disconnected terminal can still lose a race during replication. Review its conflicts before confirming a scarce resource or completing a financial workflow.

```ts
const displayed = await db.orders.read(orderId);
if (displayed) {
  const { id, total } = displayed.row;
  await db.orders.compareAndSet(id, displayed.version, { total, table: "A8" });
}
```

| Concurrent operations | Application pattern |
| --- | --- |
| Two desks booking one slot | Give both desks the same preassigned UUIDv4 for that slot. Use create and wait for the authoritative result before promising a booking. |
| Duplicate form submission | Persist one UUIDv4 per intent. Retry create with that ID and inspect the existing row on a duplicate. Each insert generates a fresh ID. |
| Inventory count corrections | Read the version with the count. Reconcile conflicting adjustments against the stock ledger. Offline writes alone cannot guarantee stock availability. |
| Payment and void | Use version checks and separate payment-provider idempotency keys. A record conflict never reverses a charge. |

Type parameters describe the expected application schema. Validate business fields at your own trust boundary. Drift enforces the transport and JSON shape. It cannot infer your business rules from TypeScript types.

## Verify

```sh
npm ci
npm run check
npm test
DATABASE_URL=postgres://localhost/drift_test npm run test:integration
```

The integration suite builds a release server, owns port 8080 and writes to a random app in the supplied disposable database. It exercises authentication, concurrent edits, replay, compaction, rollback, interruption and restart. It intentionally terminates a child server and holds a database lock until timeout. Run the load harness separately against a fresh app.

## Deployment scope

A queued sale can still encounter a conflict. Treat payment authorization, settlement and inventory constraints as separate application responsibilities. Use payment-provider idempotency keys and keep cardholder data out of Drift. Each mutation is evaluated independently. There is no atomic multi-record business transaction or row-level read filtering. Direct edits to unrelated PostgreSQL tables do not enter the feed. Validate device security, backups, recovery and workload capacity before accepting live orders.
