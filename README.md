# Drift

**An offline-first database for Node.js applications.** Read and write JSON documents in SQLite, subscribe to local changes, and synchronize selected collections through a self-hosted Rust service backed by PostgreSQL.

Drift works wherever you need a local working copy. A desktop editor can save drafts during a network outage. A field application can record observations and sync them later. A background process can follow a single collection. You choose the documents, the access rules and how to handle competing edits.

[SDK and receipts](docs/sdk.md) · [Replication protocol](docs/protocol.md) · [Deployment](docs/operations.md) · [Benchmarks](docs/performance.md) · [Failure tests](docs/reliability.md)

## Try it offline

Use Node.js 24 or newer. From the repository root, run `npm ci` and `npm run build`. Save this as `example.mjs` and run `node example.mjs`.

```js
import { drift } from "./dist/index.js";

const db = await drift.connect("workspace", { file: "local.sqlite" });
const stop = db.tasks.onChange(change => console.log(change.type, change.id));

const task = await db.tasks.insert({ title: "Review proposal", status: "open" });
console.log(await db.tasks.where({ status: "open" }).page({ limit: 20 }));
console.log(task.mutationId);

stop();
db.$drift.close();
```

The write resolves after SQLite commits. If no server URL is configured, the change stays queued. Reopen the same file with replication enabled to send it. For use in another project, run `npm pack` in this checkout, install the generated tarball and import from `@raohasham/drift`.

## Run a local sync service

Run `npm run dev` with Docker Compose installed. This creates local credentials in the ignored .drift directory and starts PostgreSQL and Drift. The development endpoint listens on 127.0.0.1:8080. Keep the generated credentials private.

Save this as `sync.mjs` and run `node --env-file=.drift/client.env sync.mjs` from another shell.

```js
import { drift } from "./dist/index.js";

const db = await drift.connect("workspace", { file: "local.sqlite" });
try {
  const task = await db.tasks.insert({ title: "Publish notes", status: "open" });
  const receipt = await task.confirmed(10_000);
  console.log(receipt);
} finally {
  db.$drift.close();
}
```

A receipt identifies one mutation. An accepted write has a server sequence number. A rejection includes a reason. A timeout leaves the write queued or awaiting its receipt. Save the mutation ID and check again with `db.$drift.confirm(id)`, including after a process restart.

## Choose the right subscription

```ts
const open = db.tasks.where({ status: "open" });
const stop = open.onChange(({ type, id, row }) => updateView(type, id, row));
const first = await open.page({ limit: 50 });
if (first.next) {
  const next = await open.page({ limit: 50, after: first.next });
}
```

Use onChange for incremental updates and subscribe for a complete live array. The latter maintains a local view and copies the matching array on each change. The first query on a field builds a SQLite index. Use worker mode for latency-sensitive applications.

## Inspect replication

```js
import { dashboard } from "@raohasham/drift";

const inspector = await dashboard(db);
console.log(inspector.url);
```

Open the private loopback URL on the same machine. Follow queue depth, filter pending mutations, and inspect conflict and rejection counts. The inspector omits document contents. Call `inspector.close()` before closing the database. The terminal view is available through `monitor(db)` for inline clients.

## Understand the guarantees

- Each application has an ordered PostgreSQL feed. The service enforces collection read and write grants. A client can narrow its selection further with the collections option.
- Updates use version checks. Competing offline writes can be rejected after reconnecting. Inspect conflicts and denied writes separately. Independent authorized writes continue syncing.
- One database file belongs to one application and replication scope. For multi-account apps, use separate files and set the [identity option](docs/sdk.md#connections) from first use.
- Transactions cover local persistence and replication checkpoints. Cross-document business operations, external side effects and row-level authorization remain application concerns.
- This release uses protocol v3. Upgrade the service, grants and clients together using the [migration guide](docs/operations.md).

## Develop and test

```sh
npm ci
npm run check
npm test
DATABASE_URL=postgres://localhost/drift_test npm run test:integration
```

Use a disposable UTF-8 PostgreSQL database, stable Rust with Clippy and rustfmt, and the OpenSSL CLI and development libraries. Stop Compose first because the integration suite starts its own service on port 8080. The suite exercises lost replies, process crashes, stale edits, grant isolation, snapshot catch-up and lock timeouts. See the [performance guide](docs/performance.md) for replay, subscription and sustained reliability tests.
