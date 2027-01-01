import { randomUUID } from "node:crypto";
import { drift } from "../dist/index.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import assert from "node:assert/strict";
assert.ok(
  process.env.DRIFT_URL && process.env.DRIFT_TOKEN,
  "Use the disposable Compose environment",
);
const slot = randomUUID();
const root = mkdtempSync(tmpdir() + "/drift-booking-");
const clients = [];
try {
  const claims = [];
  for (const team of ["blue", "green"]) {
    const file = root + "/" + team;
    const db = await drift.connect("workspace", { file, url: "" });
    try {
      const request = await db.slots.create(slot, { team });
      claims.push({ file, mutation: request.mutationId });
    } finally {
      db.$drift.close();
    }
  }
  const receipts = await Promise.all(
    claims.map(async ({ file, mutation }) => {
      const db = await drift.connect("workspace", {
        file,
        collections: ["slots"],
      });
      clients.push(db);
      return db.$drift.confirm(mutation);
    }),
  );
  assert.equal(receipts.filter((r) => r.status === "accepted").length, 1);
  assert.equal(receipts.filter((r) => r.reason === "conflict").length, 1);
  const [a, b] = await Promise.all(clients.map((db) => db.slots.get(slot)));
  assert.deepEqual(a, b);
  console.log("Confirmed booking", a);
} finally {
  for (const db of clients) db.$drift.close();
  rmSync(root, { recursive: true, force: true });
}
