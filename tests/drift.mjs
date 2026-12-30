import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { drift } from "../dist/index.js";

function fixture(t) {
  const dir = mkdtempSync(tmpdir() + "/drift-");
  const clients = [];
  t.after(() => {
    for (const db of clients) db.$drift.close();
    rmSync(dir, { recursive: true });
  });
  return async (file, online = false) => {
    const db = await drift.connect(process.env.DRIFT_APP ?? "pos", {
      file: dir + "/" + file,
      url: online ? "ws://127.0.0.1:8080" : "",
    });
    clients.push(db);
    return db;
  };
}
async function until(predicate) {
  for (let i = 0; i < 300; i++) {
    if (await predicate()) return;
    await sleep(30);
  }
  assert.fail("Replication timed out");
}
test("offline snapshots, unsubscribe, rollback and restart", async (t) => {
  const open = fixture(t);
  const db = await open("a");
  const sizes = [];
  const stop = db.orders.subscribe((rows) => sizes.push(rows.length));
  const { id } = await db.orders.insert({ total: 250 });
  await db.orders.replace(id, { total: 300 });
  await assert.rejects(db.orders.insert({ total: NaN }));
  stop();
  await db.orders.delete(id);
  assert.deepEqual(sizes, [0, 1, 1]);
  db.$drift.close();
  const reopened = await open("a");
  assert.deepEqual(await reopened.orders.all(), []);
  assert.equal(reopened.$drift.status().pending, 3);
});
test(
  "two terminals converge across offline edits, pagination and deletion",
  { skip: !process.env.DRIFT_INTEGRATION },
  async (t) => {
    const open = fixture(t);
    let a = await open("a");
    const { id } = await a.orders.insert({ total: 250 });
    for (let i = 0; i < 17; i++) await a.items.insert({ i });
    a.$drift.close();
    a = await open("a", true);
    await until(() => !a.$drift.status().pending);
    let b = await open("b", true);
    const read = async (db) =>
      (await db.orders.all()).find((row) => row.id === id);
    await until(
      async () =>
        (await read(b))?.total === 250 &&
        !b.$drift.status().pending &&
        b.$drift.status().cursor === a.$drift.status().cursor,
    );
    b.$drift.close();
    b = await open("b");
    await b.orders.replace(id, { total: 500 });
    b.$drift.close();
    await a.orders.replace(id, { total: 350 });
    await until(() => !a.$drift.status().pending);
    b = await open("b", true);
    await until(() => !b.$drift.status().pending);
    assert.equal(b.$drift.conflicts()[0].data.total, 500);
    assert.equal((await read(b)).total, 350);
    await b.orders.delete(id);
    await until(async () => !(await read(a)));
  },
);

test(
  "replays an unacknowledged write after connection loss exactly once",
  { skip: !process.env.DRIFT_INTEGRATION },
  async (t) => {
    const { WebSocketServer, WebSocket } = await import("ws");
    const { once } = await import("node:events");
    const proxy = new WebSocketServer({ port: 0, host: "127.0.0.1" });
    await once(proxy, "listening");
    let attempts = 0;
    proxy.on("connection", (client, request) => {
      const upstream = new WebSocket("ws://127.0.0.1:8080" + request.url, {
        headers: { authorization: request.headers.authorization },
      });
      client.on("message", (raw) => {
        const send = () => upstream.send(raw.toString());
        if (upstream.readyState === WebSocket.OPEN) send();
        else upstream.once("open", send);
      });
      upstream.on("message", (raw) => {
        if (raw.toString() === "null") return;
        if (++attempts === 1) client.terminate();
        else if (client.readyState === WebSocket.OPEN)
          client.send(raw.toString());
      });
      client.on("close", () => upstream.close());
    });
    const db = await drift.connect(process.env.DRIFT_APP, {
      url: "ws://127.0.0.1:" + proxy.address().port,
      file: ":memory:",
    });
    t.after(() => {
      db.$drift.close();
      proxy.close();
    });
    const { id } = await db.receipts.insert({ amount: 250 });
    await until(() => !db.$drift.status().pending);
    assert.ok(attempts >= 2);
    assert.equal(db.$drift.status().conflicts, 0);
    assert.equal(
      (await db.receipts.all()).filter((row) => row.id === id).length,
      1,
    );
  },
);
