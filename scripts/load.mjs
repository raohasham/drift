import { strict as assert } from "node:assert";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";
import { drift } from "../dist/index.js";

const [clients = 16, writes = 100, groups = 1] = process.argv
  .slice(2)
  .map(Number);
assert.ok(
  [clients, writes, groups].every((n) => Number.isSafeInteger(n) && n > 0),
);
assert.ok(
  groups <= 128 && clients % groups === 0,
  "Provide equal-sized groups, up to 128",
);
const partitions = Array.from({ length: groups }, (_, i) => ({
  collection: groups === 1 ? "orders" : "records_" + i,
  expected: new Map(),
  high: 0n,
}));
const port = Number(process.env.DRIFT_LOAD_PORT ?? 8080);
assert.ok(Number.isInteger(port) && port >= 1 && port <= 65535);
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
    const { collection, expected } = partitions[i % groups];
    const db = await drift.connect(app, { file: dir + "/" + i, url: "" });
    try {
      for (let j = 0; j < writes; j++) {
        const before = now();
        const row = await db[collection].insert({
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
      const partition = partitions[i % groups];
      const db = await connect(app, {
        file: dir + "/" + i,
        url: "ws://127.0.0.1:" + port,
        collections: groups === 1 ? undefined : [partition.collection],
      });
      terminals.push({ db, partition });
    }),
  );
  const drained = new Set();
  const verified = new Set();
  let verifiedCopies = 0;
  while (verified.size < clients) {
    if (now() - queued > 180000)
      throw Error(
        "Timed out: " +
          JSON.stringify(
            await Promise.all(terminals.map(({ db }) => db.$drift.status())),
          ),
      );
    const stats = await Promise.all(
      terminals.map(({ db }) => db.$drift.status()),
    );
    for (const [index, { db, partition }] of terminals.entries()) {
      const status = stats[index];
      assert.notEqual(status.state, "blocked", status.error);
      assert.equal(status.conflicts, 0);
      assert.equal(status.rejected, 0);
      if (status.pending === 0 && !drained.has(db)) {
        latencies.push(now() - queued);
        drained.add(db);
      }
      if (BigInt(status.cursor) > partition.high)
        partition.high = BigInt(status.cursor);
    }
    if (drained.size === clients) {
      for (const { db, partition } of terminals) {
        if (
          !verified.has(db) &&
          BigInt((await db.$drift.status()).cursor) === partition.high
        ) {
          const rows = (await db[partition.collection].all()).filter(
            (row) => row.run === run,
          );
          assert.equal(rows.length, partition.expected.size);
          for (const row of rows)
            assert.deepEqual(row, partition.expected.get(row.id));
          for (const other of partitions)
            if (other !== partition)
              assert.deepEqual(await db[other.collection].page({ limit: 1 }), {
                rows: [],
                next: null,
              });
          verifiedCopies += rows.length;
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
      groups,
      verifiedCopies,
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
  await Promise.all(terminals.map(({ db }) => db.$drift.close()));
  rmSync(dir, { recursive: true, force: true });
}
