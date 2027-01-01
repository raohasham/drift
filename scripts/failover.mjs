import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { cpSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";
import { drift } from "../dist/index.js";

const root = mkdtempSync(tmpdir() + "/drift-ha-");
const primary = root + "/primary";
const standby = root + "/standby";
const app = "failover-" + randomBytes(10).toString("hex");
const token = randomBytes(32).toString("hex");
const started = new Set();
const services = [];
const clients = [];
function run(tool, args) {
  execFileSync(tool, args, {
    timeout: 45000,
    stdio: ["ignore", "ignore", "inherit"],
  });
}
function start(dir, port) {
  run("pg_ctl", [
    "-D",
    dir,
    "-l",
    dir + ".log",
    "-o",
    "-p " +
      port +
      " -k " +
      root +
      " -c listen_addresses='' -c wal_keep_size=64MB",
    "-w",
    "start",
  ]);
  started.add(dir);
}
function stop(dir) {
  run("pg_ctl", ["-D", dir, "-m", "fast", "-w", "stop"]);
  started.delete(dir);
}
async function query(port, statement) {
  const db = new pg.Client({
    host: root,
    port,
    user: "drift",
    database: "postgres",
    connectionTimeoutMillis: 3000,
  });
  await db.connect();
  try {
    return (await db.query(statement)).rows[0];
  } finally {
    await db.end();
  }
}
async function until(test, ms = 30000) {
  const deadline = Date.now() + ms;
  while (!(await test())) {
    if (Date.now() > deadline)
      assert.fail("Timed out waiting for " + test.toString());
    await sleep(50);
  }
}
async function service(port, quota) {
  const env = {
    ...process.env,
    DRIFT_APP: app,
    DRIFT_TOKEN: token,
    DRIFT_BIND: "127.0.0.1:" + port,
    DATABASE_URL:
      "host=" +
      root +
      "," +
      root +
      " port=5432,5433 user=drift dbname=postgres",
  };
  delete env.DRIFT_DEVICES;
  delete env.DRIFT_MIGRATE;
  delete env.DRIFT_MAX_HISTORY_BYTES;
  if (quota) env.DRIFT_MAX_HISTORY_BYTES = String(quota);
  const child = spawn("target/release/drift-server", [], {
    env,
    stdio: "inherit",
  });
  services.push(child);
  const http = "http://127.0.0.1:" + port;
  await until(async () => {
    assert.equal(child.exitCode, null);
    try {
      return (
        (await fetch(http + "/readyz")).ok &&
        (await (await fetch(http + "/metrics")).text()).includes(
          "drift_notification_connected 1",
        )
      );
    } catch {
      return false;
    }
  });
  return http;
}
async function open(http, name) {
  const db = await drift.connect(app, {
    url: http.replace("http:", "ws:"),
    file: root + "/" + name + ".sqlite",
    token,
  });
  clients.push(db);
  return db;
}
try {
  run("initdb", [
    "-D",
    primary,
    "-U",
    "drift",
    "--auth-local=trust",
    "--auth-host=reject",
    "--locale=C",
    "-E",
    "UTF8",
  ]);
  cpSync(primary, standby, { recursive: true });
  writeFileSync(standby + "/standby.signal", "");
  writeFileSync(
    standby + "/postgresql.auto.conf",
    "primary_conninfo = 'host=" + root + " port=5432 user=drift'\n",
  );
  start(primary, 5432);
  start(standby, 5433);
  await until(
    async () =>
      (
        await query(
          5432,
          "SELECT count(*)::int AS n FROM pg_stat_replication WHERE state='streaming'",
        )
      ).n === 1,
  );
  const a = await service(8170);
  const b = await service(8171);
  const writer = await open(a, "writer");
  const reader = await open(b, "reader");
  await until(() => reader.$drift.status().state === "online");
  const row = await writer.reports.insert({ state: "draft" });
  assert.equal((await row.confirmed()).status, "accepted");
  await until(async () => !!(await reader.reports.get(row.id)), 4000);
  const { lsn } = await query(
    5432,
    "SELECT pg_current_wal_flush_lsn()::text AS lsn",
  );
  assert.match(lsn, /^[0-9A-F]+\/[0-9A-F]+$/);
  await until(
    async () =>
      (
        await query(
          5433,
          "SELECT pg_last_wal_replay_lsn() >= '" + lsn + "'::pg_lsn AS caught",
        )
      ).caught,
  );
  stop(primary);
  await until(async () => !(await fetch(a + "/readyz")).ok);
  const edit = await writer.reports.replace(row.id, { state: "submitted" });
  assert.equal((await edit.confirmed(250)).status, "timeout");
  assert.equal(writer.$drift.status().pending, 1);
  run("pg_ctl", ["-D", standby, "-w", "promote"]);
  await until(async () => (await fetch(a + "/readyz")).ok);
  assert.equal((await edit.confirmed(45000)).status, "accepted");
  await until(
    async () => (await reader.reports.get(row.id))?.state === "submitted",
  );
  const count = await query(
    5433,
    "SELECT count(*)::int AS n FROM drift_events",
  );
  assert.equal(count.n, 2);
  const limited = await service(8172, 1);
  const constrained = await open(limited, "quota");
  const extra = await constrained.reports.insert({ state: "pending" });
  await until(() => constrained.$drift.status().state === "blocked");
  assert.equal(constrained.$drift.status().error, "history_full");
  assert.equal(constrained.$drift.status().pending, 1);
  constrained.$drift.close();
  const resumed = await open(b, "quota");
  assert.equal(
    (await resumed.$drift.confirm(extra.mutationId)).status,
    "accepted",
  );
  console.log(
    "Verified cross-instance delivery, streaming replication, promotion, queued replay and storage limit recovery.",
  );
} finally {
  for (const db of clients) db.$drift.close();
  for (const service of services)
    if (service.exitCode === null && service.signalCode === null) {
      const closed = once(service, "exit");
      service.kill();
      await closed;
    }
  for (const dir of started) stop(dir);
  rmSync(root, { recursive: true, force: true });
}
