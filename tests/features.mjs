import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { dashboard, drift } from "../dist/index.js";
import { WebSocketServer } from "ws";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";

for (const mode of ["connect", "connectWorker"]) {
  test(
    mode +
      " filtered snapshots and changes track membership in both directions",
    async (t) => {
      const db = await drift[mode]("workspace", { file: ":memory:", url: "" });
      t.after(() => db.$drift.close());
      const query = db.tasks.where({ done: false });
      const deltas = [],
        snapshots = [];
      const stop = query.onChange((change) => deltas.push(change));
      const unsubscribe = query.subscribe((rows) => snapshots.push(rows));
      const task = await db.tasks.insert({ done: true });
      await db.tasks.replace(task.id, { done: false, value: "first" });
      const update = await db.tasks.replace(task.id, {
        done: false,
        value: "second",
      });
      assert.equal((await update.confirmed(1)).status, "timeout");
      await db.tasks.replace(task.id, { done: true });
      assert.deepEqual(
        snapshots.map((rows) => rows.length),
        [0, 1, 1, 0],
      );
      assert.equal(snapshots[1][0].value, "first");
      assert.deepEqual(
        deltas.map((delta) => delta.type),
        ["insert", "update", "delete"],
      );
      assert.equal(deltas[2].row, null);
      stop();
      unsubscribe();
      await db.tasks.replace(task.id, { done: false });
      assert.equal(deltas.length, 3);
      assert.equal(snapshots.length, 4);
      assert.equal((await query.all())[0].id, task.id);
    },
  );
  test(
    mode + " indexed fields distinguish JSON types and keyset pages are stable",
    async (t) => {
      const db = await drift[mode]("workspace", { file: ":memory:", url: "" });
      t.after(() => db.$drift.close());
      for (const value of [true, 1, null, false, "1"])
        await db.docs.insert({ value });
      for (let i = 0; i < 7; i++) await db.docs.insert({ tag: "A", rank: i });
      for (const value of [true, 1, null, false, "1"])
        assert.equal((await db.docs.where({ value }).all()).length, 1);
      for (const value of [[], {}, [1], { x: 3 }]) {
        await db.docs.insert({ value });
        const literal = JSON.stringify(value);
        const exact = db.docs.where({ value: literal });
        assert.deepEqual(await exact.all(), []);
        const match = await db.docs.insert({ value: literal });
        assert.deepEqual(await exact.all(), [match]);
        assert.deepEqual((await exact.page()).rows, [match]);
      }
      const query = db.docs.where({ tag: "A" });
      let page = await query.page({ limit: 2 });
      const rows = [...page.rows];
      while (page.next) {
        page = await query.page({ limit: 2, after: page.next });
        rows.push(...page.rows);
      }
      assert.equal(rows.length, 7);
      assert.deepEqual(rows, await query.all());
      await assert.rejects(query.page({ limit: 0 }));
      assert.throws(() => db.docs.where({ "x') OR 1=1": 1 }));
    },
  );
  test(
    mode +
      " confirmations can outlive their timeout and never serialize with the row",
    async (t) => {
      const db = await drift[mode]("workspace", { file: ":memory:", url: "" });
      t.after(() => db.$drift.close());
      const row = await db.items.insert({ value: 1 });
      assert.deepEqual(Object.keys(row).sort(), ["id", "value"]);
      assert.equal((await row.confirmed(1)).status, "timeout");
      assert.equal((await db.$drift.status()).pending, 1);
      await assert.rejects(db.$drift.confirm(randomUUID()), /Unknown/);
      const wait = row.confirmed(2000);
      const assertion = assert.rejects(wait, /closed/);
      await db.$drift.close();
      await assertion;
    },
  );
}
test("unspecified denial isolates a single mutation without losing other queued work", async (t) => {
  const root = mkdtempSync(tmpdir() + "/drift-legacy-");
  const file = root + "/db";
  const server = new WebSocketServer({ port: 0, host: "127.0.0.1" });
  await once(server, "listening");
  const db = await drift.connect("legacy", { file, url: "" });
  const first = await db.a.insert({ v: 1 });
  const second = await db.b.insert({ v: 2 });
  db.$drift.close();
  let seq = 0;
  server.on("connection", (socket) =>
    socket.on("message", (raw) => {
      const { writes } = JSON.parse(raw);
      if (writes.some((x) => x.collection === "a"))
        socket.send(JSON.stringify({ error: "write_forbidden" }));
      else
        socket.send(
          JSON.stringify({
            more: false,
            through: writes.length ? String(seq + 1) : null,
            events: writes.map((write) => ({
              seq: String(++seq),
              accepted: true,
              mutation: write.mutation,
              write,
            })),
          }),
        );
    }),
  );
  const sync = await drift.connect("legacy", {
    file,
    url: "ws://127.0.0.1:" + server.address().port,
    token: randomUUID(),
  });
  t.after(() => {
    sync.$drift.close();
    server.close();
    rmSync(root, { recursive: true, force: true });
  });
  assert.equal(
    (await sync.$drift.confirm(first.mutationId, 2000)).reason,
    "write_forbidden",
  );
  assert.equal(
    (await sync.$drift.confirm(second.mutationId, 2000)).status,
    "accepted",
  );
});
test("local inspector only serves redacted metadata on its capability URL", async (t) => {
  const db = await drift.connect("workspace", { file: ":memory:", url: "" });
  const view = await dashboard(db);
  t.after(() => {
    view.close();
    db.$drift.close();
  });
  await db.tasks.insert({ text: "do not include this" });
  assert.equal((await fetch(new URL("/", view.url))).status, 404);
  const reply = await fetch(view.url + "status");
  assert.match(reply.headers.get("cache-control"), /no-store/);
  const body = await reply.text();
  assert.doesNotMatch(body, /do not include/);
  assert.equal(JSON.parse(body).queue[0].collection, "tasks");
});

test("a lost acknowledgement takes precedence over a later write denial", async (t) => {
  const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(server, "listening");
  let committed;
  server.on("connection", (socket) =>
    socket.on("message", (raw) => {
      const { cursor, writes } = JSON.parse(raw);
      if (writes.length && !committed) {
        committed = writes[0];
        socket.terminate();
      } else if (writes.length)
        socket.send(
          JSON.stringify({
            error: "write_forbidden",
            denied: [committed.mutation],
          }),
        );
      else
        socket.send(
          JSON.stringify({
            more: false,
            through: null,
            events:
              cursor === "0"
                ? [
                    {
                      write: committed,
                      accepted: true,
                      seq: "1",
                      mutation: committed.mutation,
                    },
                  ]
                : [],
          }),
        );
    }),
  );
  const db = await drift.connect("recovery", {
    file: ":memory:",
    token: randomUUID(),
    url: "ws://127.0.0.1:" + server.address().port,
  });
  t.after(() => {
    db.$drift.close();
    server.close();
  });
  const result = await db.tasks.insert({ label: "committed" });
  assert.equal((await result.confirmed(5000)).status, "accepted");
  assert.equal(db.$drift.rejected().length, 0);
  assert.equal((await db.tasks.get(result.id)).label, "committed");
});
