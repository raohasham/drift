import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { readFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";
import { drift } from "../dist/index.js";

const { DATABASE_URL, DRIFT_APP: app, DRIFT_TOKEN: token } = process.env;
assert.match(app ?? "", /^load-[\w-]+$/);
assert.ok(token && DATABASE_URL);
const [mode = "verify", clients = 200, perClient = 5000] = process.argv
  .slice(2)
  .map((s, i) => (i ? Number(s) : s));
assert.ok(Number.isSafeInteger(clients) && clients >= 2 && clients <= 256);
assert.ok(
  Number.isSafeInteger(perClient) && perClient > 0 && perClient <= 100000,
);
const total = clients * perClient;
const sql = new pg.Client({ connectionString: DATABASE_URL });
await sql.connect();
const started = Date.now();
const children = [];
const replicas = [];
const root = mkdtempSync(tmpdir() + "/drift-scale-");
async function until(test, ms = 600000) {
  const limit = Date.now() + ms;
  while (!(await test())) {
    if (Date.now() > limit) throw Error("Scale test timed out");
    await sleep(100);
  }
}
async function start(index) {
  const port = 8190 + index;
  const child = spawn("target/release/drift-server", [], {
    stdio: "inherit",
    env: {
      ...process.env,
      DRIFT_BIND: "127.0.0.1:" + port,
      DRIFT_MIGRATE: "0",
    },
  });
  children.push(child);
  await until(() => {
    assert.equal(child.exitCode, null);
    return fetch("http://127.0.0.1:" + port + "/readyz").then(
      (r) => r.ok,
      () => false,
    );
  }, 15000);
  return "ws://127.0.0.1:" + port;
}
try {
  if (mode === "seed") {
    await sql.query(readFileSync("src/schema.sql", "utf8"));
    const prior = await sql.query(
      "SELECT 1 FROM drift_events WHERE app=$1 LIMIT 1",
      [app],
    );
    assert.equal(prior.rowCount, 0, "Use a new disposable app");
    for (let base = 0; base < total; base += 10000) {
      await sql.query(
        `WITH seed AS MATERIALIZED (
 SELECT gen_random_uuid() AS record,gen_random_uuid() AS mutation,
 'group_'||(i/$4::int) AS collection,i FROM generate_series($2::int,$3::int) i
 )
 INSERT INTO drift_events(app,mutation,collection,record,accepted,payload)
 SELECT $1,mutation,collection,record,true,
 format('{"mutation":"%s","collection":"%s","id":"%s","base":null,"data":{"ordinal":%s}}',mutation,collection,record,i) FROM seed ORDER BY i`,
        [app, base, Math.min(base + 10000, total) - 1, perClient],
      );
    }
    console.log(
      JSON.stringify({ app, seeded: total, seedMs: Date.now() - started }),
    );
  } else {
    assert.equal(mode, "verify");
    const count = await sql.query(
      "SELECT count(*) FROM drift_events WHERE app=$1",
      [app],
    );
    assert.equal(Number(count.rows[0].count), total, "Seed a fresh run first");
    const hosts = [await start(0), await start(1)];
    for (let i = 0; i < clients; i++) {
      const name = "group_" + i;
      const db = await drift.connect(app, {
        url: hosts[i % 2],
        file: root + "/" + i,
        collections: [name, "shared"],
      });
      replicas.push({ db, name });
    }
    const targets = new Map(
      (
        await sql.query(
          "SELECT collection,max(seq) AS last FROM drift_events WHERE app=$1 GROUP BY collection",
          [app],
        )
      ).rows.map((row) => [row.collection, row.last]),
    );
    const seen = new Uint8Array(total);
    const complete = new Set();
    await until(async () => {
      for (const [i, { db, name }] of replicas.entries()) {
        if (complete.has(i)) continue;
        const status = db.$drift.status();
        assert.notEqual(status.state, "blocked", status.error);
        if (status.state !== "online" || BigInt(status.cursor) === 0n) continue;
        if (status.cursor !== targets.get(name)) continue;
        const rows = await db[name].all();
        assert.equal(rows.length, perClient);
        for (const { ordinal } of rows) {
          assert.equal(Math.floor(ordinal / perClient), i);
          assert.equal(seen[ordinal], 0);
          seen[ordinal] = 1;
        }
        assert.deepEqual(await db["group_" + ((i + 1) % clients)].all(), []);
        complete.add(i);
        if (complete.size % 20 === 0)
          console.log(
            JSON.stringify({
              completed: complete.size,
              ms: Date.now() - started,
            }),
          );
      }
      return complete.size === clients;
    });
    assert.ok(seen.every((value) => value === 1));
    const bootstrapMs = Date.now() - started;
    const writes = await Promise.all(
      replicas.map(({ db }, index) => db.shared.insert({ index })),
    );
    const confirmations = await Promise.all(
      writes.map((w) => w.confirmed(120000)),
    );
    assert.ok(confirmations.every((r) => r.status === "accepted"));
    const high = confirmations
      .map((r) => BigInt(r.seq))
      .reduce((a, b) => (a > b ? a : b));
    await until(() =>
      replicas.every(({ db }) => BigInt(db.$drift.status().cursor) === high),
    );
    const expected = writes.sort((a, b) => (a.id < b.id ? -1 : 1));
    for (const { db } of replicas) {
      assert.deepEqual(await db.shared.all(), expected);
      assert.equal(db.$drift.status().pending, 0);
    }
    console.log(
      JSON.stringify({
        app,
        clients,
        verifiedRecords: total,
        verifiedSharedCopies: clients * clients,
        bootstrapMs,
        sharedMs: Date.now() - started - bootstrapMs,
        peakMiB: process.resourceUsage().maxRSS / 1024,
      }),
    );
  }
} finally {
  for (const { db } of replicas) db.$drift.close();
  for (const child of children)
    if (child.exitCode === null && child.signalCode === null) {
      const stopped = once(child, "exit");
      child.kill();
      await stopped;
    }
  await sql.end();
  rmSync(root, { recursive: true, force: true });
}
