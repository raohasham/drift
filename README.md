# Drift

Drift gives Node.js 24+ applications a durable SQLite write queue, local subscriptions and WebSocket replication through a Rust service backed by PostgreSQL. This is an early single-application release for trusted terminals.

## Try it locally

Run `npm ci && npm run build` in this checkout. Save the example as `example.mjs` and run `node example.mjs`. For another project, run `npm pack` here and install the resulting tarball there. Import from `@raohasham/drift` after installing.

```js
import { drift } from "./dist/index.js";

const db = await drift.connect("my-app");
const stop = db.orders.subscribe(orders => console.table(orders));
const order = await db.orders.insert({ total: 250 });
await db.orders.replace(order.id, { total: 300 });
console.log(db.$drift.status());
stop();
db.$drift.close();
```

Writes resolve after SQLite commits. Closing immediately preserves unsent writes. Without DRIFT_URL, the database stays local. Use one open client per file, with a separate durable file for each terminal. The default is my-app.sqlite in the current directory. Keep each file paired with the same server history.

## Replicate

Use stable Rust and a dedicated UTF-8 PostgreSQL database. The service creates its table and indexes on startup. Give the service account schema creation rights for initialization.

```sh
export DATABASE_URL=postgres://localhost/drift
export DRIFT_APP=my-app
export DRIFT_TOKEN="$(openssl rand -hex 32)"
cargo run --locked --release
```

Provide the same token to clients through their environment and set DRIFT_URL to ws://127.0.0.1:8080 for local development. Keep the client open for continuous replication. The service binds to 127.0.0.1:8080 by default. Override DRIFT_BIND for other listeners. Use a TLS reverse proxy with WebSocket upgrades and a wss:// URL for remote clients. PostgreSQL transport uses NoTls and requires a trusted local connection or secure tunnel.

```ts
import { drift, monitor } from "@raohasham/drift";

const db = await drift.connect<{ orders: { total: number } }>("my-app", {
  file: "terminal-1.sqlite",
});
const stopMonitor = monitor(db);
process.once("SIGINT", () => {
  stopMonitor();
  db.$drift.close();
});
```

The terminal debugger samples queue depth every half second and shows the cursor, connection state, last error and conflict count. Call stopMonitor before closing. Subscriptions deliver an immediate snapshot and subsequent full snapshots. Call the returned function to unsubscribe. Use all() to read once and delete(id) to queue a tombstone. Use plain JSON objects without an id field, integer minor units for money, and collection names of 1–64 ASCII letters, digits or underscores excluding then. Each encoded mutation is limited to 60,000 bytes.

## Consistency and recovery

Each local write references its preceding mutation. Pending writes overlay committed records. PostgreSQL serializes appends per application under a transaction advisory lock so committed sequence order is safe for incremental reads. Retries reuse the mutation UUID. WebSocket notifications prompt clients to fetch pages of 16 events, with a ten-second fallback poll and randomized reconnect backoff.

The first edit based on the current head wins. A stale edit and subsequent dependent edits become conflicts. SQLite commits the feed cursor, accepted heads, queue removals and local conflicts together. Review db.$drift.conflicts() against current rows, submit any corrected replacement and call db.$drift.dismiss(mutation) when reviewed. Dismissal removes the local review entry only.

## Verification

Run `npm test` for local checks. With a disposable server on the default port and matching DRIFT_APP and DRIFT_TOKEN, run `DRIFT_INTEGRATION=1 npm test`. Tests write records to that application. Run `cargo fmt --check` and `cargo clippy --locked -- -D warnings` for Rust checks.

## Deployment boundaries

Every token holder can read the entire application history including rejected edits and submit arbitrary writes. There is no per-user authorization, history compaction, payment validation or multi-record atomicity. The feed covers writes through Drift only. Keep card data out of Drift. Before live POS use, enforce device identity, permissions and business invariants, plan retention and backup recovery, and load-test reconnects and initial replay. SQLite runs synchronously on the Node thread. Benchmark large collections before deployment.
