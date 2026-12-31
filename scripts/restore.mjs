import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { drift } from "../dist/index.js";

const root = mkdtempSync(tmpdir() + "/drift-backup-");
const app = "restore_" + randomBytes(10).toString("hex");
const databases = [];
const containers = [];
const clients = [];
function docker(args, input) {
  return execFileSync("docker", args, {
    input,
    timeout: 60000,
    maxBuffer: 16 * 1024 * 1024,
  });
}
function pg(cmd, args, input) {
  return docker(
    ["compose", "exec", "-T", "db", cmd, "-U", "drift", ...args],
    input,
  );
}
async function wait(condition) {
  for (let i = 0; i < 150; i++) {
    if (await condition()) return;
    await sleep(100);
  }
  assert.fail("Recovery check timed out");
}
async function create(name, backup) {
  const db = app + "_" + name;
  pg("createdb", [db]);
  databases.push(db);
  if (backup)
    pg(
      "pg_restore",
      ["--exit-on-error", "--single-transaction", "-d", db],
      backup,
    );
  return serve(db);
}
async function serve(db) {
  const server = docker([
    "compose",
    "run",
    "--no-deps",
    "--rm",
    "-d",
    "-p",
    "127.0.0.1::8080",
    "-e",
    "DRIFT_APP=" + app,
    "-e",
    "DATABASE_URL=host=/var/run/postgresql user=drift dbname=" + db,
    "server",
  ])
    .toString()
    .trim();
  containers.push(server);
  const host = docker(["port", server, "8080/tcp"]).toString().trim();
  assert.match(host, /^127\.0\.0\.1:\d+$/);
  await wait(() =>
    fetch("http://" + host + "/readyz").then(
      (r) => r.ok,
      () => false,
    ),
  );
  return "ws://" + host;
}
async function open(file, url) {
  const db = await drift.connect(app, {
    file: root + "/" + file,
    url,
    identity: "backup-test",
  });
  clients.push(db);
  return db;
}
try {
  assert.ok(process.env.DRIFT_TOKEN, "Use the Compose client environment");
  const primary = await create("primary");
  const replica = await serve(databases[0]);
  const record = randomUUID();
  const claims = await Promise.all(
    [primary, replica].map(async (url, index) => {
      const file = "claim-" + index;
      const local = await open(file, "");
      const claim = await local.slots.create(record, { owner: index });
      local.$drift.close();
      const client = await open(file, url);
      const result = await client.$drift.confirm(claim.mutationId);
      return { client, result, index };
    }),
  );
  const winners = claims.filter((c) => c.result.status === "accepted");
  assert.equal(winners.length, 1);
  assert.equal(claims.filter((c) => c.result.reason === "conflict").length, 1);
  for (const { client } of claims) {
    assert.deepEqual(await client.slots.get(record), {
      id: record,
      owner: winners[0].index,
    });
    client.$drift.close();
  }
  console.log(
    "Two independent service processes resolved concurrent offline claims to the same owner.",
  );
  const source = await open("source", primary);
  const writes = [];
  for (let i = 0; i < 100; i++)
    writes.push(await source.notes.insert({ index: i }));
  const deleted = await source.notes.delete(writes[5].id);
  assert.equal((await deleted.confirmed()).status, "accepted");
  const snapshot = await source.notes.all();
  const file = pg("pg_dump", ["-Fc", databases[0]]);
  const after = await source.notes.insert({ index: 101 });
  assert.equal((await after.confirmed()).status, "accepted");
  source.$drift.close();
  const restored = await create("restored", file);
  const recovered = await open("fresh", restored);
  await wait(
    async () => (await recovered.notes.all()).length === snapshot.length,
  );
  assert.deepEqual(await recovered.notes.all(), snapshot);
  assert.equal(await recovered.notes.get(writes[5].id), undefined);
  await assert.rejects(
    recovered.notes.create(writes[5].id, { index: 5 }),
    /already used/,
  );
  const stale = await open("source", restored);
  const offline = await stale.notes.insert({ index: 102 });
  await wait(() => stale.$drift.status().state === "blocked");
  assert.equal(stale.$drift.status().error, "history_mismatch");
  assert.equal(stale.$drift.status().pending, 1);
  stale.$drift.close();
  const rejoined = await open("source", primary);
  assert.equal(
    (await rejoined.$drift.confirm(offline.mutationId)).status,
    "accepted",
  );
  assert.equal((await rejoined.notes.all()).length, 101);
  console.log(
    "Restored 99 rows and one tombstone, detected stale history and delivered the pending write on the original service.",
  );
} finally {
  for (const db of clients) db.$drift.close();
  for (const id of containers) docker(["stop", id]);
  for (const database of databases) pg("dropdb", [database]);
  rmSync(root, { recursive: true, force: true });
}
