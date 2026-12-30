import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { DatabaseSync } from "node:sqlite";
import { drift } from "../dist/index.js";
import { Store } from "../dist/store.js";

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
