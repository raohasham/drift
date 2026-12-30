import { strict as assert } from "node:assert";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";
import { drift } from "../dist/index.js";

const [clients = 16, writes = 100] = process.argv.slice(2).map(Number);
assert.ok([clients, writes].every((n) => Number.isSafeInteger(n) && n > 0));
const { DRIFT_APP: app, DRIFT_TOKEN: token } = process.env;
assert.ok(
  app?.startsWith("load-") && token,
  "Use a disposable load-* application",
);
const dir = mkdtempSync(tmpdir() + "/drift-load-");
const terminals = [];
const workers = process.env.DRIFT_WORKERS === "1";
const run = randomUUID();
const total = clients * writes;
const local = [];
const latencies = [];
const expected = new Map();
const loop = monitorEventLoopDelay({ resolution: 10 });
const now = () => performance.now();
const round = (n) => Math.round(n * 100) / 100;
function summary(samples) {
  samples.sort((a, b) => a - b);
  const pct = (p) => round(samples[Math.ceil(samples.length * p) - 1]);
  return { p50: pct(0.5), p95: pct(0.95), p99: pct(0.99), max: pct(1) };
}
try {
  const start = now();
  for (let i = 0; i < clients; i++) {
    const db = await drift.connect(app, { file: dir + "/" + i, url: "" });
    try {
      for (let j = 0; j < writes; j++) {
        const before = now();
        const row = await db.orders.insert({
          run,
          terminal: i,
          number: j,
          total: 100 + j,
          notes: "x".repeat(128),
        });
        local.push(now() - before);
        expected.set(row.id, row);
      }
    } finally {
      db.$drift.close();
    }
  }
  const queued = now();
  loop.enable();
  await Promise.all(
    Array.from({ length: clients }, async (_, i) => {
      const connect = workers ? drift.connectWorker : drift.connect;
      terminals.push(
        await connect(app, { file: dir + "/" + i, url: "ws://127.0.0.1:8080" }),
      );
    }),
  );
  const drained = new Set();
  const verified = new Set();
  let high = 0n;
  while (verified.size < clients) {
    if (now() - queued > 180000)
      throw Error(
        "Timed out: " +
          JSON.stringify(terminals.map((db) => db.$drift.status())),
      );
    const stats = await Promise.all(terminals.map((db) => db.$drift.status()));
    for (const [index, db] of terminals.entries()) {
      const status = stats[index];
      assert.notEqual(status.state, "blocked", status.error);
      assert.equal(status.conflicts, 0);
      if (status.pending === 0 && !drained.has(db)) {
        latencies.push(now() - queued);
        drained.add(db);
      }
      if (BigInt(status.cursor) > high) high = BigInt(status.cursor);
    }
    if (drained.size === clients) {
      for (const db of terminals) {
        if (
          !verified.has(db) &&
          BigInt((await db.$drift.status()).cursor) === high
        ) {
          const rows = (await db.orders.all()).filter((row) => row.run === run);
          assert.equal(rows.length, total);
          for (const row of rows) assert.deepEqual(row, expected.get(row.id));
          verified.add(db);
        }
      }
    }
    if (verified.size < clients) await sleep(10);
  }
  const elapsed = now() - queued;
  console.log(
    JSON.stringify({
      workers,
      clients,
      writes,
      total,
      verifiedCopies: verified.size * total,
      queueMs: round(queued - start),
      insertMs: summary(local),
      clientDrainMs: summary(latencies),
      convergenceMs: round(elapsed),
      writesPerSecond: round((total * 1000) / elapsed),
      loopP99Ms: round(loop.percentile(99) / 1e6),
      nodePeakMiB: round(process.resourceUsage().maxRSS / 1024),
    }),
  );
} finally {
  loop.disable();
  await Promise.all(terminals.map((db) => db.$drift.close()));
  rmSync(dir, { recursive: true, force: true });
}
