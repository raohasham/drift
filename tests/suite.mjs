import { spawn, execFileSync } from "node:child_process";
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
const limited = randomBytes(32).toString("hex");
const assigned = randomBytes(32).toString("hex");
const visibleId = randomUUID();
const hiddenId = randomUUID();
const devices = [
  ["assigned", assigned, ["tasks"]],
  ["limited", limited, []],
  ["writer", token, ["*"]],
  ["reader", reader, []],
  ["cashier", cashier, ["orders"]],
].map(([name, key, write]) => ({
  name,
  read: ["assigned", "limited"].includes(name) ? ["tasks"] : ["*"],
  records: name === "assigned" ? [visibleId] : undefined,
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
async function request(writes, extra = {}, key = token) {
  const ws = new WebSocket(url + "/v3/" + app, {
    headers: { authorization: "Bearer " + key },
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
    "invalid credentials keep the queue intact and denied writes are isolated",
    async () => {
      const invalid = await connect("x".repeat(32));
      await invalid.tasks.insert({ title: "draft" });
      await wait(() => invalid.$drift.status().state === "blocked");
      assert.equal(invalid.$drift.status().error, "HTTP 401");
      assert.equal(invalid.$drift.status().pending, 1);
      const readOnly = await connect(reader);
      const local = await readOnly.tasks.insert({ title: "restricted" });
      assert.equal((await local.confirmed()).reason, "write_forbidden");
      assert.equal(readOnly.$drift.status().pending, 0);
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
    "documents with embedded NUL survive replay, update and deletion",
    async () => {
      const first = write({ nested: { text: "a\u0000b" } });
      const initial = await request([first]);
      assert.deepEqual(initial.events.at(-1).write, first);
      assert.deepEqual(await request([first]), initial);
      const edit = {
        ...write({ text: "updated" }),
        id: first.id,
        base: first.mutation,
      };
      const remove = { ...write(null), id: first.id, base: edit.mutation };
      const result = await request([edit, remove], {
        cursor: initial.through,
        anchor: first.mutation,
      });
      assert.deepEqual(
        result.events.map((event) => event.accepted),
        [true, true],
      );
      const reuse = { ...write({}), id: first.id, base: remove.mutation };
      const retry = await request([reuse], {
        cursor: result.through,
        anchor: remove.mutation,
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
  await check(
    "mixed batch isolates denied chains and confirms unrelated writes across restart",
    async () => {
      const file = root + "/mixed.sqlite";
      const offline = await connect(cashier, file, "");
      const denied = await offline.inventory.insert({ count: 2 });
      const valid = await offline.orders.insert({ total: 25 });
      const dependent = await offline.inventory.replace(denied.id, {
        count: 3,
      });
      assert.equal((await valid.confirmed(5)).status, "timeout");
      offline.$drift.close();
      const db = await connect(cashier, file);
      const [first, second, third] = await Promise.all(
        [denied, valid, dependent].map((r) => db.$drift.confirm(r.mutationId)),
      );
      assert.equal(first.reason, "write_forbidden");
      assert.equal(second.status, "accepted");
      assert.equal(third.reason, "dependency_rejected");
      assert.equal(db.$drift.status().pending, 0);
      assert.equal(await db.inventory.get(denied.id), undefined);
      const later = await db.orders.replace(valid.id, { total: 26 });
      assert.equal((await later.confirmed()).status, "accepted");
      db.$drift.close();
      const reopened = await connect(cashier, file, "");
      assert.deepEqual(await reopened.$drift.confirm(valid.mutationId), second);
      assert.equal(reopened.$drift.rejected().length, 2);
      reopened.$drift.dismiss(denied.mutationId);
      assert.equal(reopened.$drift.rejected().length, 1);
    },
  );
  await check(
    "confirmed receipts track competing claims, including worker rejection",
    async () => {
      const id = randomUUID();
      const first = await connect();
      const winner = await first.claims.create(id, { value: 1 });
      const accepted = await winner.confirmed();
      assert.equal(accepted.status, "accepted");
      const worker = await drift.connectWorker(app, {
        url,
        file: ":memory:",
        token,
      });
      try {
        const loser = await worker.claims.create(id, { value: 2 });
        const outcome = await loser.confirmed();
        assert.equal(outcome.status, "rejected");
        assert.equal(outcome.reason, "conflict");
        assert.equal((await worker.claims.get(id)).value, 1);
      } finally {
        await worker.$drift.close();
      }
    },
  );
  await check(
    "read grants constrain snapshot and incremental traffic, including concurrent writes",
    async () => {
      const db = await connect();
      const secret = await db.privateNotes.insert({ value: "private" });
      const task = await db.tasks.insert({ title: "before" });
      const writes = [];
      for (let i = 0; i < 80; i++)
        writes.push(await db.tasks.replace(task.id, { title: String(i) }));
      for (let i = 0; i < 70; i++)
        writes.push(await db.tasks.insert({ title: String(i) }));
      assert.equal((await writes.at(-1).confirmed()).status, "accepted");
      const snapshot = await request([], { snapshot: "0" }, limited);
      assert.equal(snapshot.more, true);
      assert.equal(snapshot.events.length, 64);
      assert.ok(snapshot.events.every((e) => e.write?.collection === "tasks"));
      assert.equal(
        (await request([], { collections: ["privateNotes"] }, limited)).error,
        "read_forbidden",
      );
      const change = await db.tasks.replace(task.id, { title: "after" });
      assert.equal((await change.confirmed()).status, "accepted");
      const end = snapshot.events.at(-1);
      const last = await request(
        [],
        { snapshot: snapshot.snapshot, cursor: end.seq, anchor: end.mutation },
        limited,
      );
      assert.equal(last.events.length, 7);
      const merged = [...snapshot.events, ...last.events];
      assert.equal(
        merged.find((e) => e.write.id === task.id).write.data.title,
        "79",
      );
      const tip = merged.at(-1);
      const tail = await request(
        [],
        { cursor: tip.seq, anchor: tip.mutation },
        limited,
      );
      assert.equal(tail.events.length, 1);
      assert.equal(tail.events[0].write.data.title, "after");
      const replica = await connect(limited);
      await wait(
        async () => (await replica.tasks.get(task.id))?.title === "after",
      );
      assert.equal(await replica.privateNotes.get(secret.id), undefined);
      const file = root + "/scope.sqlite";
      const narrow = await drift.connect(app, {
        file,
        url,
        token,
        collections: ["tasks"],
      });
      clients.push(narrow);
      await wait(async () => (await narrow.tasks.all()).length === 71);
      assert.equal(await narrow.privateNotes.get(secret.id), undefined);
      narrow.$drift.close();
      const mismatch = await connect(token, file);
      await wait(() => mismatch.$drift.status().state === "blocked");
      assert.equal(mismatch.$drift.status().error, "scope_mismatch");
    },
  );
  await check(
    "record grants protect bootstrap, incremental reads, writes and checkpoint scope",
    async () => {
      const source = await connect();
      const hidden = await source.tasks.create(hiddenId, { private: true });
      const visible = await source.tasks.create(visibleId, {
        label: "allowed",
      });
      assert.equal((await visible.confirmed()).status, "accepted");
      const snapshot = await request([], { snapshot: "0" }, assigned);
      assert.deepEqual(
        snapshot.events.map((e) => e.write.id),
        [visibleId],
      );
      const full = await request([], {}, assigned);
      assert.deepEqual(
        full.events.map((e) => e.write.id),
        [visibleId],
      );
      const denied = await request(
        [
          {
            ...write({ private: false }),
            collection: "tasks",
            id: hiddenId,
            base: hidden.mutationId,
          },
        ],
        {},
        assigned,
      );
      assert.equal(denied.error, "write_forbidden");
      const last = await hidden.confirmed();
      assert.equal(
        (
          await request(
            [],
            { anchor: hidden.mutationId, cursor: last.seq },
            assigned,
          )
        ).error,
        "history_mismatch",
      );
      const file = root + "/assignment.sqlite";
      const db = await connect(assigned, file);
      await wait(async () => !!(await db.tasks.get(visibleId)));
      assert.equal(await db.tasks.get(hiddenId), undefined);
      const change = await db.tasks.replace(visibleId, { label: "updated" });
      assert.equal((await change.confirmed()).status, "accepted");
      const removed = await source.tasks.delete(hiddenId);
      assert.equal((await removed.confirmed()).status, "accepted");
      db.$drift.close();
      const wider = await connect(limited, file);
      await wait(() => wider.$drift.status().state === "blocked");
      assert.equal(wider.$drift.status().error, "scope_mismatch");
      const delta = await request(
        [],
        { cursor: snapshot.events[0].seq, anchor: visible.mutationId },
        assigned,
      );
      assert.deepEqual(
        delta.events.map((e) => e.mutation),
        [change.mutationId],
      );
    },
  );
  const certificate = root + "/loopback.crt";
  const privateKey = root + "/loopback.key";
  execFileSync("openssl", [
    "req",
    "-x509",
    "-newkey",
    "ec",
    "-pkeyopt",
    "ec_paramgen_curve:P-256",
    "-nodes",
    "-days",
    "1",
    "-subj",
    "/CN=localhost",
    "-addext",
    "subjectAltName=IP:127.0.0.1",
    "-out",
    certificate,
    "-keyout",
    privateKey,
  ]);
  const tests = spawn(
    process.execPath,
    [
      "--test",
      "--test-concurrency=1",
      "tests/drift.mjs",
      "tests/races.mjs",
      "tests/failures.mjs",
      "tests/edge.mjs",
      "tests/features.mjs",
    ],
    {
      stdio: "inherit",
      env: {
        ...env,
        DRIFT_INTEGRATION: "1",
        DRIFT_TOKEN: token,
        NODE_EXTRA_CA_CERTS: certificate,
        DRIFT_TEST_KEY: privateKey,
      },
    },
  );
  assert.equal((await once(tests, "exit"))[0], 0);
} finally {
  for (const db of clients) db.$drift.close();
  await stop();
  await sql.end();
  rmSync(root, { recursive: true, force: true });
}
