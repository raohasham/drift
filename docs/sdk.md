# SDK guide

## Connections

```ts
import { drift } from "@raohasham/drift";

type Workspace = {
  tasks: { title: string; status: "open" | "done" };
  tags: { label: string };
};

const db = await drift.connectWorker<Workspace>("workspace", {
  file: "projects-account-42.sqlite",
  identity: "account-42",
  collections: ["tasks", "tags"],
});
```

The default file is the application name followed by .sqlite. Use a durable local filesystem and one open client per file. Both connection modes accept file, identity, url, token, collections and an optional [maxLocalBytes limit](recovery.md#storage-limits). The URL and token default to DRIFT_URL and DRIFT_TOKEN. Set url to an empty string for explicit offline use. Use a secure wss:// URL outside loopback. Supply only the base URL. The SDK appends the protocol path.

For a multi-account application, set `identity` to a stable, nonsecret account identifier when creating each file. The SDK stores it in SQLite and checks it on every open, including offline and in worker mode. It refuses a different value or an omitted identity on a bound file. A file created without an identity cannot be relabeled. To adopt this option, first reconcile any pending work under the original account, preserve the original file and bootstrap a new file. Keep separate files for different scopes. This option guards against accidental file reuse. It provides neither authentication nor encryption. The server authorizes the bearer token independently.

The inline client runs SQLite on the calling thread. Worker mode runs database and replication work on a dedicated Node worker, trades additional memory for a more responsive main thread and bounds outstanding operations. Await worker controls, including close. Awaiting the inline controls also works. Type parameters convey application types, and runtime validation checks the wire format and JSON constraints. Validate application-specific fields separately.

## Writing and confirming

| Method | Local effect |
| --- | --- |
| insert(data) | Allocate a new UUIDv4 and return the row with a confirmation handle. |
| create(id, data) | Claim a supplied UUIDv4. Reuse of a locally known ID, including a deleted ID, fails. |
| replace(id, data) | Replace the entire visible document using its current version. |
| delete(id) | Queue a tombstone. |
| compareAndSet(id, version, data) | Require the displayed version to remain current. Pass null to delete. |

All writes return a mutationId and a confirmed(timeoutMs) method. These properties are non-enumerable and stay out of document JSON. The default wait is 15 seconds. To resume after a restart, persist the mutation ID and call confirm on the same client file.

```ts
const result = await db.tasks.insert({ title: "Draft", status: "open" });
const receipt = await result.confirmed(5_000);
if (receipt.status === "accepted") {
  console.log(receipt.seq);
} else if (receipt.status === "rejected") {
  console.log(receipt.reason);
} else {
  console.log("Check this mutation again", result.mutationId);
}
```

A timeout does not cancel a write. Retrying insert produces a new ID. To protect against duplicate submissions, generate one stable ID for the intent, persist it and use create. Independent clients must use the same ID to contend for the same resource. Server acceptance confirms a committed mutation even if a later update supersedes it.

## Stale edits

```ts
const displayed = await db.tasks.read(id);
if (displayed) {
  const change = await db.tasks.compareAndSet(id, displayed.version, {
    title: displayed.row.title,
    status: "done",
  });
  console.log(await change.confirmed());
}
```

A version mismatch already visible in SQLite rejects the call before queueing. When disconnected clients race, the first edit accepted for the current base wins. Keep the version with the UI state that produced the edit. After a stale save, fetch the latest state and reconcile explicitly.

## Queries and subscriptions

| Method | Behavior |
| --- | --- |
| get(id) | One local row or undefined. |
| read(id) | The row and its version from the same read. |
| all() | All visible matches, ordered by ascending UUID. |
| where(fields) | Equality conditions joined with AND. |
| page({ limit, after }) | An exclusive keyset page with rows and next. Defaults to 50, maximum 1,000. |
| subscribe(listener) | Initial array followed by new arrays when matches change. Returns an unsubscribe function. |
| onChange(listener) | Future changes only. Returns an unsubscribe function. |

Filters accept up to eight top-level scalar fields. Use ASCII identifiers up to 63 characters beginning with a letter or underscore. JSON null differs from an absent field. True differs from 1. String equality requires a JSON string, so filtering for `"[]"` excludes an empty array. SQLite builds reusable expression indexes when reading filtered rows. Index creation can take time on a large file. Keep the set of queried fields bounded. Pages reflect local state when read, so concurrent insertions before the cursor require a refresh.

A subscription starts at the current visible state. If a callback saves versions 2 and 3, registers a snapshot listener and then saves version 4, the new listener sees 3 followed by 4. An onChange listener registered at the same point receives only 4. Unsubscribing during a callback stops delivery of the remaining changes in that page.

A change contains type, id and row. An item entering a filter produces insert, a matching edit produces update and a departure produces delete with a null row. Reconciliation can reverse an optimistic change. A replication page emits the net visible change per record. An acknowledgement that leaves the visible version unchanged produces no redundant event. Treat snapshots as immutable. Full arrays still incur copying and worker messaging costs. Choose onChange for large views.

## Diagnostics and recovery

| Control | Purpose |
| --- | --- |
| $drift.status() | Read the state, last error, cursor and pending, conflict and rejection counts. |
| $drift.pending() | Inspect the next batch, up to 32 mutations and 500,000 encoded bytes. |
| $drift.confirm(id, timeoutMs) | Wait for a specific local mutation. Unknown IDs fail. |
| $drift.conflicts() | Inspect local edits rejected because their base lost a race. |
| $drift.rejected() | Inspect denied writes and dependent edits with reasons. |
| $drift.dismiss(id) | Remove a reviewed rejection or conflict while retaining the receipt. |
| $drift.close() | Stop replication and release SQLite. Unsent work persists. Outstanding confirmation waits reject. |

After a permission denial, the local projection falls back to the last accepted state. Review the rejected chain before submitting a new change. Correcting a grant alone never silently reapplies a rejected edit. The engine tracks dependency chains within a record. It cannot infer application dependencies between separate documents.

Application names allow 1–64 ASCII letters, digits, underscores or hyphens. Collections allow the same except hyphens and the reserved name then. Use plain JSON objects without top-level id, mutationId or confirmed fields. Each encoded mutation is limited to 60,000 bytes, depth to 32 levels and numeric magnitude to the safe integer range.
