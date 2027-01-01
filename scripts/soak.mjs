import { strict as assert } from "node:assert";
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { drift } from "../dist/index.js";

const {
  DRIFT_APP: app,
  DRIFT_TOKEN: token,
  DRIFT_URL: url = "ws://127.0.0.1:8080",
} = process.env;
assert.ok(app?.startsWith("load-") && token, "Use a fresh load-* application");
const seconds = Number(process.argv[2] ?? 3600);
const size = Number(process.argv[3] ?? 6);
const pause = Number(process.argv[4] ?? 150);
assert.ok(Number.isSafeInteger(pause) && pause >= 0 && pause <= 10000);
assert.ok(
  Number.isSafeInteger(seconds) &&
    seconds > 0 &&
    Number.isSafeInteger(size) &&
    size >= 2 &&
    size <= 64,
);
const root = mkdtempSync(tmpdir() + "/drift-soak-");
const clients = [];
const expected = new Map();
const recent = [];
const start = Date.now();
let lastRound = start;
function checkContinuity() {
  const now = Date.now();
  assert.ok(
    now >= lastRound && now - lastRound <= 60000,
    "Clock change or test interrupted for longer than 60 seconds",
  );
  lastRound = now;
}
const run = randomUUID();
const collection = "records_" + run.replaceAll("-", "");
let rounds = 0,
  writes = 0,
  restarts = 0,
  checks = 0;
async function open(i, online) {
  clients[i]?.$drift.close();
  clients[i] = await drift.connect(app, {
    file: root + "/" + i,
    url: online ? url : "",
    token,
  });
}
async function verify() {
  const deadline = Date.now() + 30000;
  for (;;) {
    const states = clients.map((db) => db.$drift.status());
    if (
      states.every(
        (s) =>
          s.state === "online" &&
          !s.pending &&
          !s.rejected &&
          !s.conflicts &&
          s.cursor === states[0].cursor,
      )
    )
      break;
    if (Date.now() > deadline)
      throw Error("Did not converge " + JSON.stringify(states));
    await sleep(50);
  }
  for (const db of clients) {
    const rows = await db[collection].all();
    assert.equal(rows.length, expected.size);
    for (const row of rows) assert.deepEqual(row, expected.get(row.id));
    checks += rows.length;
  }
}
try {
  for (let i = 0; i < size; i++) await open(i, true);
  while (Date.now() - start < seconds * 1000) {
    const offline = rounds % size;
    await open(offline, false);
    const sent = [];
    for (const [index, db] of clients.entries()) {
      const table = db[collection];
      const data = { index, round: rounds, revision: 0 };
      const inserted = await table.insert(data);
      const id = inserted.id;
      sent.push([index, inserted.mutationId]);
      const revised = { ...data, revision: 1 };
      const updated = await table.compareAndSet(
        id,
        inserted.mutationId,
        revised,
      );
      sent.push([index, updated.mutationId]);
      expected.set(id, { ...revised, id });
      recent.push({ index, id });
      if (recent.length > size * 20) {
        const oldest = recent.shift();
        assert.equal(oldest.index, index);
        const deleted = await table.delete(oldest.id);
        sent.push([index, deleted.mutationId]);
        expected.delete(oldest.id);
      }
    }
    await open(offline, true);
    restarts++;
    const receipts = await Promise.all(
      sent.map(([index, id]) => clients[index].$drift.confirm(id, 30000)),
    );
    assert.ok(receipts.every((r) => r.status === "accepted"));
    writes += sent.length;
    rounds++;
    checkContinuity();
    if (rounds % 10 === 0) {
      await verify();
      console.log(
        JSON.stringify({
          seconds: (Date.now() - start) / 1000,
          rounds,
          writes,
          checks,
          rss: process.memoryUsage().rss,
        }),
      );
    }
    await sleep(pause);
  }
  await verify();
  checkContinuity();
  console.log(
    JSON.stringify({
      seconds: (Date.now() - start) / 1000,
      clients: size,
      rounds,
      writes,
      restarts,
      checks,
      peakMiB: process.resourceUsage().maxRSS / 1024,
    }),
  );
} finally {
  for (const db of clients) db.$drift.close();
  rmSync(root, { recursive: true, force: true });
}
