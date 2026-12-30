import { spawn } from "node:child_process";
import { randomBytes, randomUUID, createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";
import assert from "node:assert/strict";
import WebSocket from "ws";
import { drift } from "../dist/index.js";
import { DatabaseSync } from "node:sqlite";
import { readFileSync } from "node:fs";

const url = "ws://127.0.0.1:8080";
const http = "http://127.0.0.1:8080";
const app = "test-" + randomUUID();
const token = randomBytes(32).toString("hex");
const reader = randomBytes(32).toString("hex");
const cashier = randomBytes(32).toString("hex");
const devices = [
  ["writer", token, ["*"]],
  ["reader", reader, []],
  ["cashier", cashier, ["orders"]],
].map(([name, key, write]) => ({
  name,
  sha256: createHash("sha256").update(key).digest("hex"),
  write,
}));
const root = mkdtempSync(tmpdir() + "/drift-suite-");
const config = root + "/devices.json";
writeFileSync(config, JSON.stringify(devices));
const env = {
  ...process.env,
  DRIFT_APP: app,
  DRIFT_DEVICES: config,
  DRIFT_BIND: "127.0.0.1:8080",
};
delete env.DRIFT_TOKEN;
const clients = [];
let server;
const sql = new pg.Client({ connectionString: env.DATABASE_URL });
async function wait(fn) {
  for (let i = 0; i < 600; i++) {
    if (await fn()) return;
    await sleep(40);
  }
  throw Error("Timed out");
}
async function start() {
  server = spawn(
    process.env.DRIFT_BINARY ?? "target/release/drift-server",
    [],
    { env, stdio: "inherit" },
  );
  await wait(async () => {
    assert.equal(server.exitCode, null);
    return fetch(http + "/readyz").then(
      (r) => r.ok,
      () => false,
    );
  });
}
async function stop(signal = "SIGTERM") {
  if (server?.pid && server.exitCode === null && server.signalCode === null) {
    const exit = once(server, "exit");
    server.kill(signal);
    await exit;
  }
}
async function connect(key = token, file = ":memory:", endpoint = url) {
  const db = await drift.connect(app, { url: endpoint, token: key, file });
  clients.push(db);
  return db;
}
async function request(writes, extra = {}) {
  const ws = new WebSocket(url + "/v2/" + app, {
    headers: { authorization: "Bearer " + token },
  });
  try {
    await once(ws, "open");
    ws.send(JSON.stringify({ cursor: "0", writes, ...extra }));
    for (;;) {
      const [raw] = await once(ws, "message", {
        signal: AbortSignal.timeout(5000),
      });
      const reply = JSON.parse(raw.toString());
      if (reply) return reply;
    }
  } finally {
    ws.close();
  }
}
async function check(name, run) {
  await run();
  for (const db of clients.splice(0)) db.$drift.close();
  console.log("✔", name);
}
function write(data) {
  return {
    collection: "orders",
    id: randomUUID(),
    mutation: randomUUID(),
    base: null,
    data,
  };
}

try {
  assert.ok(
    env.DATABASE_URL,
    "DATABASE_URL must point to a disposable PostgreSQL database",
  );
  await sql.connect();
  await start();
  await check("HTTP readiness and metrics", async () => {
    assert.equal((await fetch(http + "/livez")).status, 200);
    assert.match(
      await (await fetch(http + "/metrics")).text(),
      /drift_sessions 0/,
    );
  });
  await check(
    "invalid token and forbidden collection preserve the local queue",
    async () => {
      for (const [key, reason] of [
        ["x".repeat(32), "HTTP 401"],
        [reader, "write_forbidden"],
        [cashier, "write_forbidden"],
      ]) {
        const db = await connect(key);
        await db.inventory.insert({ quantity: 10 });
        await wait(() => db.$drift.status().state === "blocked");
        assert.equal(db.$drift.status().error, reason);
        assert.equal(db.$drift.status().pending, 1);
      }
      assert.deepEqual((await request([])).events, []);
    },
  );
  await check(
    "idempotent replay, collision rollback, invalid payload and history fork",
    async () => {
      const a = write({ total: 1 });
      const first = await request([a]);
      assert.equal(first.events.length, 1);
      assert.deepEqual(await request([a]), first);
      assert.equal(
        (await request([write({ total: 2 }), { ...a, data: { total: 3 } }]))
          .error,
        "mutation_collision",
      );
      assert.equal((await request([a, a])).error, "invalid_request");
      assert.equal(
        (await request([write({ id: 4 })])).error,
        "invalid_request",
      );
      assert.equal(
        (
          await request([write({ total: 4 })], {
            cursor: first.through,
            anchor: randomUUID(),
          })
        ).error,
        "history_mismatch",
      );
      assert.equal((await request([])).events.length, 1);
    },
  );
  await check(
    "concurrent compare-and-set has one winner and redacts stale data",
    async () => {
      const initial = write({ total: 100 });
      await request([initial]);
      const edits = Array.from({ length: 12 }, (_, i) => ({
        ...write({ total: i }),
        id: initial.id,
        base: initial.mutation,
      }));
      await Promise.all(edits.map((edit) => request([edit])));
      const feed = (await request([])).events.slice(2);
      assert.equal(feed.length, 12);
      assert.equal(feed.filter((e) => e.accepted).length, 1);
      for (const e of feed.filter((e) => !e.accepted))
        assert.equal(e.write, null);
    },
  );
  await check(
    "payload compaction preserves head, replay identity and tombstones",
    async () => {
      const a = write({ total: 100 });
      const b = { ...write({ total: 300 }), id: a.id, base: a.mutation };
      const c = { ...write(null), id: a.id, base: b.mutation };
      await request([a, b, c]);
      const compact = readFileSync("scripts/compact.sql", "utf8").replace(
        ":'app'",
        "$1",
      );
      assert.ok((await sql.query(compact, [app])).rowCount >= 2);
      const replay = (await request([a, b, c])).events.slice(-3);
      assert.deepEqual(
        replay.map((e) => e.write),
        [null, null, c],
      );
      assert.ok(replay.every((e) => e.accepted));
      const db = await connect(reader);
      await wait(() => db.$drift.status().state === "online");
      assert.ok(!(await db.orders.all()).some((row) => row.id === a.id));
    },
  );
  await check(
    "missing data never means delete and explicit tombstones cannot be reused",
    async () => {
      const first = write({ status: "sold" });
      const remove = { ...write(null), base: first.mutation, id: first.id };
      const invalid = { ...remove };
      delete invalid.data;
      const firstReply = await request([first]);
      assert.equal((await request([invalid])).error, "invalid_request");
      const cursor = firstReply.through;
      const reuse = {
        ...write({ status: "new" }),
        id: first.id,
        base: remove.mutation,
      };
      const result = await request([remove, reuse], {
        cursor,
        anchor: first.mutation,
      });
      assert.deepEqual(
        result.events.map((e) => e.accepted),
        [true, false],
      );
      const retry = await request([{ ...reuse, mutation: randomUUID() }], {
        cursor: result.through,
        anchor: reuse.mutation,
      });
      assert.equal(retry.events[0].accepted, false);
    },
  );
  await check(
    "server SIGKILL, offline writes, recovery and device attribution",
    async () => {
      const db = await connect(cashier);
      await wait(() => db.$drift.status().state === "online");
      await stop("SIGKILL");
      await wait(() => db.$drift.status().state !== "online");
      const { id } = await db.orders.insert({ total: 5 });
      for (let i = 0; i < 80; i++) await db.orders.replace(id, { total: i });
      await start();
      await wait(() => db.$drift.status().pending === 0);
      assert.equal(db.$drift.status().conflicts, 0);
      const rows = await sql.query(
        "SELECT device,accepted FROM drift_events WHERE app=$1 AND record=$2",
        [app, id],
      );
      assert.equal(rows.rowCount, 81);
      assert.ok(rows.rows.every((r) => r.device === "cashier" && r.accepted));
      const other = await connect(reader);
      await wait(
        () => other.$drift.status().cursor === db.$drift.status().cursor,
      );
      assert.equal(
        (await other.orders.all()).find((r) => r.id === id).total,
        79,
      );
    },
  );
  await check(
    "oversized page splits and UTF-8 payloads survive disk restart",
    async () => {
      const file = root + "/large.sqlite";
      let db = await connect(token, file, "");
      const text = "💬".repeat(14000);
      for (let i = 0; i < 10; i++) await db.messages.insert({ text, i });
      db.$drift.close();
      db = await connect(token, file);
      await wait(() => db.$drift.status().pending === 0);
      assert.equal(
        (await db.messages.all()).filter((row) => row.text === text).length,
        10,
      );
      db.$drift.close();
      const disk = new DatabaseSync(file);
      disk.prepare("UPDATE meta SET anchor=?").run(randomUUID());
      disk.close();
      db = await connect(token, file);
      await db.messages.insert({ text: "after fork" });
      await wait(() => db.$drift.status().state === "blocked");
      assert.equal(db.$drift.status().error, "history_mismatch");
      assert.equal(db.$drift.status().pending, 1);
    },
  );
  await check(
    "blocked database transaction times out and retries once the lock clears",
    async () => {
      const db = await connect();
      await wait(() => db.$drift.status().state === "online");
      const metrics = async () =>
        Number(
          (await (await fetch(http + "/metrics")).text()).match(
            /drift_exchange_errors_total (\d+)/,
          )[1],
        );
      const before = await metrics();
      await sql.query("BEGIN");
      let id;
      try {
        await sql.query(
          "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
          [app],
        );
        id = (await db.orders.insert({ total: 60 })).id;
        await wait(async () => (await metrics()) > before);
        assert.equal(db.$drift.status().pending, 1);
      } finally {
        await sql.query("ROLLBACK");
      }
      await wait(() => !db.$drift.status().pending);
      assert.equal(
        (
          await sql.query(
            "SELECT seq FROM drift_events WHERE app=$1 AND record=$2",
            [app, id],
          )
        ).rowCount,
        1,
      );
    },
  );
  const tests = spawn(
    process.execPath,
    ["--test", "--test-concurrency=1", "tests/drift.mjs", "tests/races.mjs"],
    {
      stdio: "inherit",
      env: { ...env, DRIFT_INTEGRATION: "1", DRIFT_TOKEN: token },
    },
  );
  assert.equal((await once(tests, "exit"))[0], 0);
} finally {
  for (const db of clients) db.$drift.close();
  await stop();
  await sql.end();
  rmSync(root, { recursive: true, force: true });
}
