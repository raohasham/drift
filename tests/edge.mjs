import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { existsSync, truncateSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { DatabaseSync } from "node:sqlite";
import { drift, inspectFile, copyVerifiedFile } from "../dist/index.js";
import { Store } from "../dist/store.js";
import { Subscriptions } from "../dist/query.js";

function file(t) {
  const root = mkdtempSync(tmpdir() + "/drift-edge-");
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return root + "/db.sqlite";
}
test("bad values cannot poison later writes", async (t) => {
  const db = await drift.connect("pos", { url: "", file: ":memory:" });
  t.after(() => db.$drift.close());
  const cycle = {};
  cycle.me = cycle;
  const deep = Array.from({ length: 35 }).reduce((x) => [x], 1);
  for (const value of [
    cycle,
    Array(1000000),
    { [Symbol("ignored")]: 1 },
    Object.defineProperty({}, "hidden", { value: 1 }),
    deep,
    new Date(),
    Number.MAX_SAFE_INTEGER + 1,
    Infinity,
    undefined,
    "\uD800",
    "💬".repeat(15000),
    JSON.parse('{"__proto__":1}'),
    1n,
  ]) {
    await assert.rejects(db.orders.insert({ value }));
  }
  assert.equal(db.$drift.status().pending, 0);
  assert.equal((await db.orders.insert({ total: 1 })).total, 1);
});
test("second writer and wrong app cannot open an existing store", async (t) => {
  const options = { url: "", file: file(t) };
  const db = await drift.connect("pos", options);
  try {
    await assert.rejects(drift.connect("pos", options), /locked/);
  } finally {
    db.$drift.close();
  }
  await assert.rejects(drift.connect("other", options), /another app/);
});
test("v1 metadata migrates without dropping the checkpoint", (t) => {
  const filename = file(t);
  const old = new DatabaseSync(filename);
  old.exec(
    "CREATE TABLE meta(singleton INTEGER PRIMARY KEY,app TEXT,cursor TEXT); INSERT INTO meta VALUES(1,'pos','9007199254740993')",
  );
  old.close();
  const store = new Store(filename, "pos");
  try {
    assert.deepEqual(store.request(), {
      cursor: "9007199254740993",
      anchor: null,
      writes: [],
    });
  } finally {
    store.close();
  }
});
test("out-of-order page cannot partially acknowledge a queue or advance a cursor", () => {
  const store = new Store(":memory:", "pos");
  try {
    const write = store.enqueue("orders", undefined, { price: 5 });
    const event = {
      write,
      accepted: true,
      mutation: write.mutation,
      seq: "9007199254740993",
    };
    const page = { events: [event, event], more: false, through: null };
    assert.throws(() => store.apply(page), /order/);
    assert.throws(
      () =>
        store.apply({ ...page, events: [event], through: "9007199254740994" }),
      /Incomplete/,
    );
    assert.equal(store.status().pending, 1);
    assert.equal(store.status().cursor, "0");
    store.apply({ ...page, events: [event] });
    assert.equal(store.status().pending, 0);
    assert.equal(store.request().anchor, write.mutation);
    assert.equal(store.status().cursor, event.seq);
  } finally {
    store.close();
  }
});
test("worker orders snapshots and rejects operations after close", async (t) => {
  const options = { file: file(t), url: "" };
  const db = await drift.connectWorker("pos", options);
  const sizes = [];
  try {
    const stop = db.orders.subscribe((rows) => sizes.push(rows.length));
    const row = await db.orders.insert({ total: 2 });
    await db.orders.replace(row.id, { total: 8 });
    assert.equal((await db.orders.get(row.id)).total, 8);
    stop();
    await db.orders.delete(row.id);
    assert.equal(await db.orders.get(row.id), undefined);
    await assert.rejects(db.orders.delete(row.id), /does not exist/);
    assert.deepEqual(sizes, [0, 1, 1]);
  } finally {
    await db.$drift.close();
  }
  await assert.rejects(db.orders.all(), /closed/);
  const next = await drift.connect("pos", options);
  assert.equal(next.$drift.status().pending, 3);
  next.$drift.close();
});
test("only encrypted remote endpoints and valid app names are allowed", async () => {
  const options = {
    file: ":memory:",
    url: "ws://example.org",
    token: randomUUID(),
  };
  await assert.rejects(drift.connect("pos", options), /secure/);
  await assert.rejects(drift.connect("../pos", options), /Invalid app/);
});
test("reentrant listeners cannot call an unsubscribed observer or silently duplicate a queue entry", async (t) => {
  const db = await drift.connect("pos", { url: "", file: ":memory:" });
  t.after(() => db.$drift.close());
  let second = 0;
  let correction;
  let cancel = () => {};
  db.orders.subscribe((rows) => {
    if (rows[0]?.total === 200) {
      cancel();
      correction = db.orders.compareAndSet(
        rows[0].id,
        db.$drift.pending()[0].mutation,
        { total: 150 },
      );
    }
  });
  cancel = db.orders.subscribe(() => second++);
  const { id } = await db.orders.insert({ total: 200 });
  await correction;
  assert.equal(second, 1);
  assert.equal((await db.orders.get(id)).total, 150);
  assert.equal(db.$drift.status().pending, 2);
});

test("account change cannot inherit an identity-bound offline queue", async (t) => {
  const options = { file: file(t), url: "" };
  const a = await drift.connect("workspace", {
    ...options,
    identity: "user-A",
  });
  const original = await a.items.insert({ label: "private" });
  a.$drift.close();
  await assert.rejects(
    drift.connect("workspace", options),
    /identity mismatch/,
  );
  await assert.rejects(
    drift.connectWorker("workspace", { ...options, identity: "user-B" }),
    /identity mismatch/,
  );
  const reopened = await drift.connect("workspace", {
    ...options,
    identity: "user-A",
  });
  assert.equal(reopened.$drift.pending()[0].mutation, original.mutationId);
  reopened.$drift.close();
});

test("a checkpoint cannot pass an omitted receipt or a mismatched row", () => {
  const store = new Store(":memory:", "workspace");
  try {
    const write = store.enqueue("items", undefined, { text: "original" });
    const event = { write, seq: "2", mutation: write.mutation, accepted: true };
    const page = { through: "2", more: false };
    const unrelated = { ...write, mutation: randomUUID(), id: randomUUID() };
    assert.throws(
      () =>
        store.apply(
          {
            ...page,
            events: [
              { ...event, mutation: unrelated.mutation, write: unrelated },
            ],
          },
          undefined,
          [write.mutation],
        ),
      /Missing write/,
    );
    assert.throws(
      () =>
        store.apply(
          {
            ...page,
            events: [{ ...event, write: { ...write, id: randomUUID() } }],
          },
          undefined,
          [write.mutation],
        ),
      /Mismatched/,
    );
    assert.throws(
      () =>
        store.apply(
          {
            ...page,
            events: [
              { ...event, write: { ...write, data: { text: "modified" } } },
            ],
          },
          undefined,
          [write.mutation],
        ),
      /Mismatched/,
    );
    assert.equal(store.status().cursor, "0");
    assert.equal(store.status().pending, 1);
    store.apply({ ...page, events: [event] }, undefined, [write.mutation]);
    assert.equal(store.status().pending, 0);
  } finally {
    store.close();
  }
});

test("failed SQLite checkpoint rolls back receipt, pending queue and remote data before replay", async (t) => {
  const path = file(t);
  const initial = new Store(path, "workspace");
  const write = initial.enqueue("items", undefined, { text: "original" });
  initial.close();
  const other = {
    ...write,
    mutation: randomUUID(),
    id: randomUUID(),
    data: { text: "remote" },
  };
  const events = [other, write].map((entry, index) => ({
    write: entry,
    accepted: true,
    seq: String(index + 1),
    mutation: entry.mutation,
  }));
  const page = { events, through: "2", more: false };
  const fault = new DatabaseSync(path);
  fault.exec(
    "CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF cursor ON meta BEGIN SELECT RAISE(ABORT, 'checkpoint failure'); END",
  );
  fault.close();
  const interrupted = new Store(path, "workspace");
  try {
    const receipt = interrupted.confirmations.wait(write.mutation, 10);
    assert.throws(
      () => interrupted.apply(page, undefined, [write.mutation]),
      /checkpoint failure/,
    );
    assert.equal((await receipt).status, "timeout");
    assert.equal(interrupted.status().cursor, "0");
    assert.equal(interrupted.status().pending, 1);
  } finally {
    interrupted.close();
  }
  const inspect = new DatabaseSync(path);
  try {
    for (const name of ["heads", "receipts"])
      assert.equal(
        inspect.prepare("SELECT count(*) AS n FROM " + name).get().n,
        0,
      );
    assert.equal(
      inspect.prepare("SELECT count(*) AS n FROM documents").get().n,
      1,
    );
    inspect.exec("DROP TRIGGER fail_checkpoint");
  } finally {
    inspect.close();
  }
  const recovered = new Store(path, "workspace");
  try {
    assert.deepEqual(recovered.request().writes, [write]);
    recovered.apply(page, undefined, [write.mutation]);
    assert.equal(
      (await recovered.confirmations.wait(write.mutation)).status,
      "accepted",
    );
    assert.equal(recovered.status().pending, 0);
    assert.equal(recovered.status().cursor, "2");
  } finally {
    recovered.close();
  }
});

test("remote pages coalesce changes and preserve a newer pending local overlay", () => {
  const db = new Store(":memory:", "workspace");
  try {
    const first = {
      collection: "items",
      id: randomUUID(),
      mutation: randomUUID(),
      base: null,
      data: { n: 1 },
    };
    const next = {
      ...first,
      mutation: randomUUID(),
      base: first.mutation,
      data: { n: 2 },
    };
    const last = {
      ...next,
      mutation: randomUUID(),
      base: next.mutation,
      data: null,
    };
    const event = (write, seq) => ({
      seq,
      write,
      accepted: true,
      mutation: write.mutation,
    });
    const page = { more: false, through: null };
    const applied = db.apply({
      ...page,
      events: [event(first, "1"), event(next, "2")],
    });
    assert.equal(applied.changed.length, 1);
    assert.deepEqual(applied.changed[0].after, next);
    assert.deepEqual(db.rows("items"), [{ id: first.id, n: 2 }]);
    const local = db.enqueue("items", first.id, { n: 3 });
    const hidden = db.apply({ ...page, events: [event(last, "3")] });
    assert.deepEqual(hidden.changed, []);
    assert.deepEqual(db.rows("items"), [{ id: first.id, n: 3 }]);
    const rejected = db.apply({
      ...page,
      events: [
        { seq: "4", write: null, accepted: false, mutation: local.mutation },
      ],
    });
    assert.equal(rejected.changed.length, 1);
    assert.deepEqual(db.rows("items"), []);
    assert.equal(db.get("items", first.id).data, null);
  } finally {
    db.close();
  }
});

test("receipt tracking crosses page boundaries without accepting an unrelated final event", () => {
  const store = new Store(":memory:", "scope");
  try {
    const a = store.enqueue("items", undefined, { v: 1 });
    const b = store.enqueue("items", undefined, { v: 2 });
    const event = (write, seq) => ({
      seq,
      write,
      mutation: write.mutation,
      accepted: true,
    });
    const events = Array.from({ length: 63 }, (_, i) => ({
      seq: String(i + 1),
      accepted: false,
      mutation: randomUUID(),
      write: null,
    }));
    events.push(event(a, "64"));
    const page = store.apply({ events, more: true, through: "65" }, undefined, [
      a.mutation,
      b.mutation,
    ]);
    assert.deepEqual(page.missing, [b.mutation]);
    assert.equal(store.status().pending, 1);
    const finish = (write) =>
      store.apply(
        { events: [event(write, "65")], more: false, through: null },
        page.through,
        page.missing,
      );
    assert.throws(
      () => finish({ ...b, id: randomUUID(), mutation: randomUUID() }),
      /Missing write/,
    );
    assert.equal(store.status().cursor, "64");
    assert.equal(store.status().pending, 1);
    assert.deepEqual(finish(b).missing, []);
    assert.equal(store.status().cursor, "65");
    assert.equal(store.status().pending, 0);
  } finally {
    store.close();
  }
});

for (const mode of ["connect", "connectWorker"]) {
  test(
    mode +
      " new observers skip writes already committed inside an earlier listener",
    async (t) => {
      const db = await drift[mode]("workspace", { url: "", file: ":memory:" });
      t.after(() => db.$drift.close());
      const original = [],
        snapshots = [],
        changes = [],
        edits = [];
      db.orders.onChange(({ type, id, row }) => {
        original.push(row.total);
        if (type !== "insert") return;
        edits.push(db.orders.replace(id, { total: 2 }));
        edits.push(db.orders.replace(id, { total: 3 }));
        db.orders.subscribe((rows) => snapshots.push(rows[0].total));
        db.orders.onChange((event) => changes.push(event.row.total));
        edits.push(db.orders.replace(id, { total: 4 }));
      });
      await db.orders.insert({ total: 1 });
      await Promise.all(edits);
      assert.deepEqual(original, [1, 2, 3, 4]);
      assert.deepEqual(snapshots, [3, 4]);
      assert.deepEqual(changes, [4]);
    },
  );
}
test("stopping during a page skips its remaining changes", () => {
  const subscriptions = new Subscriptions();
  const seen = [];
  const stop = subscriptions.onChange("orders", {}, ({ id }) => {
    seen.push(id);
    stop();
  });
  subscriptions.notify(
    ["one", "two"].map((id) => ({
      name: "orders",
      id,
      after: { data: { id } },
    })),
  );
  assert.deepEqual(seen, ["one"]);
});

for (const mode of ["connect", "connectWorker"]) {
  test(
    mode +
      " rolls back SQLITE_FULL and reopens without losing the earlier pending write",
    async (t) => {
      const path = file(t);
      const db = await drift[mode]("budget", {
        url: "",
        file: path,
        maxLocalBytes: 128 * 1024,
      });
      const original = await db.notes.insert({ text: "durable" });
      await assert.rejects(
        db.notes.insert({ text: "x".repeat(56000) }),
        /full/i,
      );
      assert.deepEqual(await db.notes.all(), [original]);
      assert.equal((await db.$drift.status()).pending, 1);
      await db.$drift.close();
      const resumed = await drift[mode]("budget", {
        url: "",
        file: path,
        maxLocalBytes: 512 * 1024,
      });
      t.after(() => resumed.$drift.close());
      assert.equal(
        (await resumed.$drift.pending())[0].mutation,
        original.mutationId,
      );
      await resumed.notes.insert({ text: "x".repeat(56000) });
      assert.equal((await resumed.$drift.status()).pending, 2);
    },
  );
}

test("verified backup recovers queued edits from a corrupt local file and never replaces a destination", async (t) => {
  const path = file(t);
  const db = await drift.connect("field", {
    file: path,
    url: "",
    identity: "account",
  });
  const first = await db.notes.insert({ text: "before" });
  const last = await db.notes.replace(first.id, { text: "latest" });
  db.$drift.close();
  const copy = path + ".bak";
  assert.equal((await copyVerifiedFile(path, copy)).pending, 2);
  await assert.rejects(copyVerifiedFile(path, copy), /exists/);
  const damaged = new DatabaseSync(path);
  damaged.exec("DELETE FROM documents");
  damaged.close();
  assert.throws(() => inspectFile(path), /projection/);
  await assert.rejects(copyVerifiedFile(path, path + ".bad"), /projection/);
  assert.equal(existsSync(path + ".bad"), false);
  truncateSync(path, 100);
  assert.throws(() => inspectFile(path));
  const restored = path + ".restored";
  assert.equal((await copyVerifiedFile(copy, restored)).pending, 2);
  const recovered = await drift.connect("field", {
    file: restored,
    url: "",
    identity: "account",
  });
  t.after(() => recovered.$drift.close());
  assert.deepEqual(
    recovered.$drift.pending().map((w) => w.mutation),
    [first.mutationId, last.mutationId],
  );
  assert.equal((await recovered.notes.get(first.id)).text, "latest");
});

test("an unknown future SQLite schema is rejected before migration", async (t) => {
  const path = file(t);
  const fileDb = new DatabaseSync(path);
  fileDb.exec("PRAGMA user_version=42");
  fileDb.close();
  await assert.rejects(
    drift.connect("workspace", { url: "", file: path }),
    /Unsupported Drift SQLite schema/,
  );
  const check = new DatabaseSync(path, { readOnly: true });
  try {
    assert.equal(check.prepare("PRAGMA user_version").get().user_version, 42);
    assert.equal(
      check.prepare("SELECT count(*) n FROM sqlite_schema").get().n,
      0,
    );
  } finally {
    check.close();
  }
});
