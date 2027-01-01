import { test } from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import { createServer } from "node:https";
import { execFileSync } from "node:child_process";
import { readFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { WebSocket, WebSocketServer } from "ws";
import { drift } from "../dist/index.js";

const app = process.env.DRIFT_APP;
const url = "ws://127.0.0.1:8080";
const integration = { skip: !process.env.DRIFT_INTEGRATION, timeout: 45000 };

async function until(fn) {
  const end = Date.now() + 30000;
  while (Date.now() < end) {
    if (await fn()) return;
    await sleep(25);
  }
  assert.fail("Expected synchronized state was not reached");
}
async function bridge(t, intercept, tls) {
  const secure = tls && createServer(tls);
  const server = new WebSocketServer(
    secure ? { server: secure } : { port: 0, host: "127.0.0.1" },
  );
  secure?.listen(0, "127.0.0.1");
  await once(server, "listening");
  const peers = new Set();
  let connections = 0;
  server.on("connection", (client, req) => {
    const number = ++connections;
    const upstream = new WebSocket(url + req.url, {
      headers: { authorization: req.headers.authorization },
    });
    peers.add(upstream);
    peers.add(client);
    const destroy = () => {
      for (const peer of [upstream, client]) {
        peers.delete(peer);
        if (peer.readyState !== WebSocket.CLOSED) peer.terminate();
      }
    };
    for (const peer of [upstream, client]) {
      peer.once("error", destroy);
      peer.once("close", destroy);
    }
    client.on("message", (raw) => {
      const send = () => upstream.send(raw.toString());
      if (upstream.readyState === WebSocket.OPEN) send();
      else if (upstream.readyState === WebSocket.CONNECTING)
        upstream.once("open", send);
    });
    upstream.on("message", (raw) => {
      const page = JSON.parse(raw.toString());
      if (page === null) return;
      const deliver = () => {
        if (client.readyState === WebSocket.OPEN) client.send(raw.toString());
      };
      intercept({ number, page, deliver, destroy });
    });
  });
  t.after(() => {
    for (const peer of peers) peer.terminate();
    server.close();
    secure?.close();
  });
  return (secure ? "wss" : "ws") + "://127.0.0.1:" + server.address().port;
}
function fixture(t) {
  const root = mkdtempSync(tmpdir() + "/drift-window-");
  const clients = [];
  const collection = "items_" + randomUUID().replaceAll("-", "");
  t.after(() => {
    for (const db of clients) db.$drift.close();
    rmSync(root, { recursive: true, force: true });
  });
  return async (file, endpoint = url) => {
    const db = await drift.connect(app, {
      file: root + "/" + file,
      url: endpoint,
      collections: [collection],
    });
    clients.push(db);
    return { table: db[collection], control: db.$drift };
  };
}

test(
  "lost commit response followed by a second local edit preserves both receipts",
  integration,
  async (t) => {
    const open = fixture(t);
    let held;
    const proxy = await bridge(t, (message) => {
      if (message.number === 1 && message.page.through && !held) held = message;
      else message.deliver();
    });
    const a = await open("a", proxy);
    const first = await a.table.insert({ text: "one" });
    await until(() => held);
    const second = await a.table.replace(first.id, { text: "two" });
    held.destroy();
    const [one, two] = await Promise.all([
      first.confirmed(),
      second.confirmed(),
    ]);
    assert.equal(one.status, "accepted");
    assert.equal(two.status, "accepted");
    assert.ok(BigInt(two.seq) > BigInt(one.seq));
    assert.equal(a.control.status().conflicts, 0);
    const b = await open("b");
    await until(async () => (await b.table.get(first.id))?.text === "two");
  },
);

test(
  "later remote version wins after a delayed successful reply",
  integration,
  async (t) => {
    const open = fixture(t);
    let held;
    const proxy = await bridge(t, (message) => {
      if (message.page.through && !held) held = message;
      else message.deliver();
    });
    const a = await open("a", proxy);
    const first = await a.table.insert({ revision: 1 });
    await until(() => held);
    const b = await open("b");
    await until(async () => !!(await b.table.get(first.id)));
    const second = await b.table.replace(first.id, { revision: 2 });
    assert.equal((await second.confirmed()).status, "accepted");
    held.deliver();
    assert.equal((await first.confirmed()).status, "accepted");
    const third = await a.table.insert({ revision: 3 });
    assert.equal((await third.confirmed()).status, "accepted");
    await until(async () => (await a.table.get(first.id)).revision === 2);
    assert.equal(a.control.status().conflicts, 0);
  },
);

test(
  "interrupted snapshot resumes after restart with concurrent updates and deletes",
  integration,
  async (t) => {
    const open = fixture(t);
    const source = await open("source");
    const seed = [];
    for (let i = 0; i < 140; i++) seed.push(await source.table.insert({ i }));
    assert.equal((await seed.at(-1).confirmed()).status, "accepted");
    let secondPage;
    let pages = 0;
    const proxy = await bridge(t, (message) => {
      if (++pages === 2) secondPage = message;
      else message.deliver();
    });
    const partial = await open("replica", proxy);
    await until(() => secondPage);
    assert.equal((await partial.table.all()).length, 64);
    const first = (await partial.table.all())[0];
    const updated = await source.table.replace(first.id, { i: 1000 });
    const removed = await source.table.delete(
      secondPage.page.events[0].write.id,
    );
    const inserted = await source.table.insert({ i: 1001 });
    for (const write of [updated, removed, inserted])
      assert.equal((await write.confirmed()).status, "accepted");
    partial.control.close();
    secondPage.destroy();
    const resumed = await open("replica");
    await until(
      () => resumed.control.status().cursor === source.control.status().cursor,
    );
    assert.deepEqual(await resumed.table.all(), await source.table.all());
    assert.equal((await resumed.table.get(first.id)).i, 1000);
    assert.equal(
      await resumed.table.get(secondPage.page.events[0].write.id),
      undefined,
    );
  },
);

test(
  "a socket that stays open and stops replying is replaced automatically",
  integration,
  async (t) => {
    const open = fixture(t);
    let replies = 0;
    let recovered = false;
    const proxy = await bridge(t, (message) => {
      if (message.number > 1) {
        recovered = true;
        message.deliver();
      } else if (++replies === 1) message.deliver();
    });
    const db = await open("client", proxy);
    await until(() => db.control.status().state === "online");
    const write = await db.table.insert({ text: "survives idle stream" });
    assert.equal((await write.confirmed(100)).status, "timeout");
    assert.equal(db.control.status().pending, 1);
    assert.equal((await write.confirmed(30000)).status, "accepted");
    assert.ok(recovered);
    assert.equal((await db.table.all()).length, 1);
  },
);

test(
  "an untrusted TLS endpoint cannot consume queued writes and trusted reconnect drains every batch",
  integration,
  async (t) => {
    const open = fixture(t);
    const key = readFileSync(process.env.DRIFT_TEST_KEY);
    const untrusted = execFileSync("openssl", [
      "req",
      "-x509",
      "-new",
      "-key",
      process.env.DRIFT_TEST_KEY,
      "-days",
      "1",
      "-subj",
      "/CN=untrusted",
      "-addext",
      "subjectAltName=IP:127.0.0.1",
    ]);
    let responses = 0;
    const invalid = await bridge(t, () => responses++, {
      key,
      cert: untrusted,
    });
    const disconnected = await open("field", invalid);
    const writes = [];
    for (let index = 0; index < 65; index++)
      writes.push(
        await disconnected.table.insert({
          index,
          text: "observation " + index,
        }),
      );
    await until(() =>
      /certificate/i.test(disconnected.control.status().error ?? ""),
    );
    assert.equal(responses, 0);
    assert.equal(disconnected.control.status().pending, writes.length);
    disconnected.control.close();
    const valid = await bridge(t, ({ deliver }) => setTimeout(deliver, 100), {
      key,
      cert: readFileSync(process.env.NODE_EXTRA_CA_CERTS),
    });
    const resumed = await open("field", valid);
    const receipts = await Promise.all(
      writes.map((row) => resumed.control.confirm(row.mutationId)),
    );
    assert.ok(receipts.every((r) => r.status === "accepted"));
    assert.equal(new Set(receipts.map((r) => r.seq)).size, writes.length);
    assert.equal(resumed.control.status().pending, 0);
    const fresh = await open("observer", valid);
    await until(async () => (await fresh.table.all()).length === writes.length);
    assert.deepEqual(await fresh.table.all(), await resumed.table.all());
  },
);

test(
  "a lost reply for a NUL-containing record can replay with an offline edit and an unrelated write",
  integration,
  async (t) => {
    const open = fixture(t);
    let held;
    const proxy = await bridge(t, (message) => {
      if (message.page.through) held = message;
      else message.deliver();
    });
    const first = await open("writer", proxy);
    const original = await first.table.insert({ label: "before\u0000after" });
    await until(() => held);
    first.control.close();
    held.destroy();

    const offline = await open("writer", "");
    const updated = await offline.table.replace(original.id, {
      label: "edited\u0000label",
    });
    const independent = await offline.table.insert({ label: "independent" });
    assert.equal(offline.control.status().pending, 3);
    offline.control.close();

    const resumed = await open("writer");
    const receipts = await Promise.all(
      [original, updated, independent].map((write) =>
        resumed.control.confirm(write.mutationId),
      ),
    );
    assert.ok(receipts.every((receipt) => receipt.status === "accepted"));
    assert.equal(receipts[0].seq, held.page.through);
    assert.equal(new Set(receipts.map((receipt) => receipt.seq)).size, 3);
    assert.equal(resumed.control.status().pending, 0);
    assert.equal(resumed.control.status().conflicts, 0);

    const reader = await open("reader");
    await until(async () => (await reader.table.all()).length === 2);
    assert.deepEqual(await reader.table.all(), await resumed.table.all());
    assert.deepEqual(
      await reader.table.where({ label: "edited\u0000label" }).all(),
      [{ id: original.id, label: "edited\u0000label" }],
    );
    assert.deepEqual(await reader.table.where({ label: "edited" }).all(), []);
    const removed = await reader.table.delete(original.id);
    assert.equal((await removed.confirmed()).status, "accepted");
    await until(
      async () => (await resumed.table.get(original.id)) === undefined,
    );
    assert.deepEqual(await resumed.table.all(), [independent]);
  },
);
