import { test } from "node:test";
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { drift } from "../dist/index.js";

function directory(t) {
  const dir = mkdtempSync(tmpdir() + "/drift-race-");
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

for (const mode of ["connect", "connectWorker"]) {
  test(
    mode +
      " competing inventory adjustments use the version staff actually saw",
    async (t) => {
      const db = await drift[mode]("pos", { url: "", file: ":memory:" });
      t.after(() => db.$drift.close());
      const { id } = await db.stock.insert({ available: 10 });
      const seen = await db.stock.read(id);
      const replies = await Promise.allSettled(
        Array.from({ length: 20 }, () =>
          db.stock.compareAndSet(id, seen.version, {
            available: seen.row.available - 1,
          }),
        ),
      );
      assert.equal(replies.filter((r) => r.status === "fulfilled").length, 1);
      for (const result of replies.filter((r) => r.status === "rejected"))
        assert.match(result.reason.message, /Stale record/);
      assert.equal((await db.stock.get(id)).available, 9);
      assert.equal((await db.$drift.status()).pending, 2);
      await assert.rejects(
        db.stock.compareAndSet(id, seen.version, null),
        /Stale/,
      );
    },
  );
  test(mode + " duplicate submission and tombstoned ID reuse", async (t) => {
    const db = await drift[mode]("pos", { url: "", file: ":memory:" });
    t.after(() => db.$drift.close());
    const id = randomUUID();
    const attempts = await Promise.allSettled(
      [id, id.toUpperCase()].map((key) => db.sales.create(key, { total: 250 })),
    );
    assert.equal(attempts.filter((r) => r.status === "fulfilled").length, 1);
    assert.equal((await db.sales.get(id.toUpperCase())).id, id);
    const { version } = await db.sales.read(id);
    await db.sales.compareAndSet(id, version, null);
    await assert.rejects(db.sales.create(id, { total: 250 }), /already used/);
    assert.equal(await db.sales.read(id), undefined);
  });
}

test("SQLite recovers committed orders after abrupt process death without close", async (t) => {
  const file = directory(t) + "/crash.sqlite";
  const child = spawn(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `
 import {drift} from "./dist/index.js"
 const db=await drift.connect("pos",{file:process.env.TEST_FILE,url:""})
 for(let n=0;n<40;n++)await db.orders.insert({n,total:100+n})
 process.kill(process.pid,"SIGKILL")
 `,
    ],
    { env: { ...process.env, TEST_FILE: file }, stdio: "inherit" },
  );
  assert.deepEqual(await once(child, "exit"), [null, "SIGKILL"]);
  const db = await drift.connect("pos", { file, url: "" });
  t.after(() => db.$drift.close());
  assert.equal(db.$drift.status().pending, 40);
  const rows = await db.orders.all();
  assert.equal(rows.length, 40);
  assert.equal(
    rows.reduce((sum, r) => sum + r.total, 0),
    4780,
  );
});

const integration = { skip: !process.env.DRIFT_INTEGRATION };
async function until(predicate) {
  for (let n = 0; n < 500; n++) {
    if (await predicate()) return;
    await sleep(30);
  }
  throw Error("Convergence timed out");
}
function terminals(t) {
  const dir = directory(t);
  const open = [];
  t.after(async () => {
    for (const db of open) await db.$drift.close();
  });
  return async (file, online = true, mode = "connect") => {
    const db = await drift[mode](process.env.DRIFT_APP, {
      file: dir + "/" + file,
      url: online ? "ws://127.0.0.1:8080" : "",
    });
    open.push(db);
    return db;
  };
}

test(
  "POS payment wins, offline void and dependent correction remain reviewable after restart",
  integration,
  async (t) => {
    const open = terminals(t);
    const a = await open("a");
    const { id } = await a.orders.insert({ state: "open", total: 250 });
    let b = await open("b");
    await until(async () => !!(await b.orders.get(id)));
    const seen = await b.orders.read(id);
    b.$drift.close();
    b = await open("b", false);
    await b.orders.compareAndSet(id, seen.version, { state: "void", total: 0 });
    await b.orders.replace(id, {
      state: "void",
      total: 0,
      reason: "entry error",
    });
    b.$drift.close();
    await a.orders.compareAndSet(id, seen.version, {
      state: "paid",
      total: 250,
    });
    await until(() => !a.$drift.status().pending);
    b = await open("b");
    await until(() => !b.$drift.status().pending);
    assert.equal((await b.orders.get(id)).state, "paid");
    b.$drift.close();
    b = await open("b", false);
    const conflicts = b.$drift.conflicts();
    assert.equal(conflicts.length, 2);
    assert.equal(conflicts[1].base, conflicts[0].mutation);
    assert.equal(conflicts[1].data.reason, "entry error");
    b.$drift.dismiss(conflicts[0].mutation);
    assert.equal(b.$drift.conflicts().length, 1);
    await assert.rejects(
      b.orders.compareAndSet(id, seen.version, null),
      /Stale/,
    );
  },
);

test(
  "two disconnected desks reserve one shared slot, one booking wins",
  integration,
  async (t) => {
    const open = terminals(t);
    const slot = randomUUID();
    for (const name of ["east", "west"]) {
      const db = await open(name, false);
      await db.slots.create(slot, { desk: name });
      db.$drift.close();
    }
    const desks = await Promise.all([
      open("east"),
      open("west", true, "connectWorker"),
    ]);
    await until(async () => {
      const states = await Promise.all(desks.map((db) => db.$drift.status()));
      return states.every(
        (s) => s.pending === 0 && s.cursor === states[0].cursor,
      );
    });
    const [first, second] = await Promise.all(
      desks.map((db) => db.slots.get(slot)),
    );
    assert.deepEqual(first, second);
    const conflicts = (
      await Promise.all(desks.map((db) => db.$drift.conflicts()))
    ).flat();
    assert.equal(conflicts.length, 1);
    assert.notEqual(conflicts[0].data.desk, first.desk);
  },
);

test(
  "deleted ticket cannot be resurrected by a delayed offline edit",
  integration,
  async (t) => {
    const open = terminals(t);
    const a = await open("a");
    const { id } = await a.tickets.insert({ table: 1 });
    let b = await open("b");
    await until(async () => !!(await b.tickets.get(id)));
    b.$drift.close();
    await a.tickets.delete(id);
    await until(() => !a.$drift.status().pending);
    b = await open("b", false);
    await b.tickets.replace(id, { table: 7 });
    b.$drift.close();
    b = await open("b");
    await until(() => !b.$drift.status().pending);
    assert.equal(await b.tickets.get(id), undefined);
    assert.equal(b.$drift.conflicts()[0].data.table, 7);
  },
);
