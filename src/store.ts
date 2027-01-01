import {
  Confirmations,
  receipt,
  rejection,
  type Confirmation,
} from "./results.js";
import {
  filter,
  pageOptions,
  type Filter,
  type PageOptions,
  type Delta,
} from "./query.js";

import { DatabaseSync, type StatementSync } from "node:sqlite";
import { isDeepStrictEqual } from "node:util";
import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import {
  mutation,
  sequence,
  response,
  checkValue,
  type Write,
} from "./protocol.js";

type TouchedRecord = {
  name: string;
  id: string;
  visible?: { write: Write; body: string };
};

const recordId = z.uuidv4().toLowerCase();
const checkpoint = z.object({
  cursor: sequence,
  anchor: z.uuidv4().nullable(),
});
const counts = z.object({
  cursor: sequence,
  pending: z.int().nonnegative(),
  rejected: z.int().nonnegative(),
  conflicts: z.int().nonnegative(),
});
function decode(body: unknown): Write {
  if (typeof body !== "string") throw Error("Invalid SQLite mutation body");
  return mutation.parse(JSON.parse(body));
}
export class Store {
  private db: DatabaseSync;
  readonly confirmations = new Confirmations((id) => {
    const row = this.prepare(
      "SELECT result FROM receipts WHERE mutation=?",
    ).get(id);
    if (row) {
      const value = receipt.parse(JSON.parse(String(row["result"])));
      if (value.status === "timeout") throw Error("Invalid stored receipt");
      return value;
    }
    if (!this.prepare("SELECT 1 FROM pending WHERE mutation=?").get(id))
      throw Error("Unknown local mutation");
    return undefined;
  });
  private readonly indexed = new Set<string>();

  private readonly statements = new Map<string, StatementSync>();
  private prepare(sql: string) {
    let statement = this.statements.get(sql);
    if (!statement) {
      statement = this.db.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }
  constructor(
    file: string,
    app: string,
    identity?: string,
    maxLocalBytes?: number,
  ) {
    this.db = new DatabaseSync(file);
    try {
      const version = this.prepare("PRAGMA user_version").get()?.[
        "user_version"
      ];
      if (version !== 0 && version !== 1)
        throw Error("Unsupported Drift SQLite schema");
      if (maxLocalBytes !== undefined) {
        const size = Number(
          this.prepare("PRAGMA page_size").get()?.["page_size"],
        );
        const limit = Math.floor(
          z.int().positive().parse(maxLocalBytes) / size,
        );
        if (limit < 1 || limit > 4294967294)
          throw RangeError("Invalid SQLite page budget");
        const applied = this.prepare("PRAGMA max_page_count=" + limit).get()?.[
          "max_page_count"
        ];
        if (applied !== limit)
          throw RangeError("SQLite file exceeds maxLocalBytes");
      }
      this.db.exec(`
 PRAGMA busy_timeout=250;
 PRAGMA locking_mode=EXCLUSIVE;
 PRAGMA journal_mode=WAL;
 PRAGMA synchronous=FULL;
 `);
      this.atomic(() => {
        this.db.exec(`
 CREATE TABLE IF NOT EXISTS meta(singleton INTEGER PRIMARY KEY CHECK(singleton=1),app TEXT,cursor TEXT);
 CREATE TABLE IF NOT EXISTS heads(collection TEXT,id TEXT,body TEXT,PRIMARY KEY(collection,id));
 CREATE TABLE IF NOT EXISTS pending(position INTEGER PRIMARY KEY,mutation TEXT UNIQUE,collection TEXT,id TEXT,body TEXT);
 CREATE INDEX IF NOT EXISTS pending_record ON pending(collection,id,position);
 CREATE TABLE IF NOT EXISTS conflicts(mutation TEXT PRIMARY KEY,body TEXT);
 CREATE TABLE IF NOT EXISTS receipts(mutation TEXT PRIMARY KEY,result TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS rejected(mutation TEXT PRIMARY KEY,body TEXT NOT NULL,reason TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
 CREATE VIEW IF NOT EXISTS visible AS
 SELECT collection,id,body FROM heads h WHERE NOT EXISTS(SELECT 1 FROM pending p WHERE p.collection=h.collection AND p.id=h.id)
 UNION ALL SELECT collection,id,body FROM pending WHERE position IN (SELECT max(position) FROM pending GROUP BY collection,id);
 `);
        if (
          !this.db
            .prepare(
              "SELECT 1 FROM pragma_table_info('meta') WHERE name='anchor'",
            )
            .get()
        ) {
          this.db.exec("ALTER TABLE meta ADD COLUMN anchor TEXT");
        }
        const created = this.prepare(
          "INSERT OR IGNORE INTO meta(singleton,app,cursor) VALUES(1,?,?)",
        ).run(app, "0").changes;
        if (created && identity)
          this.prepare("INSERT INTO settings VALUES('identity',?)").run(
            identity,
          );
        const owner = this.prepare(
          "SELECT value FROM settings WHERE key='identity'",
        ).get()?.["value"];
        if (owner !== identity)
          throw Error(
            "SQLite identity mismatch. Use a separate file for this identity",
          );
        if (this.db.prepare("SELECT app FROM meta").get()?.["app"] !== app)
          throw Error("SQLite file belongs to another app");
        if (
          !this.prepare(
            "SELECT 1 FROM sqlite_schema WHERE name='documents'",
          ).get()
        ) {
          this.db.exec(`
       CREATE TABLE documents(collection TEXT NOT NULL,id TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(collection,id)) WITHOUT ROWID;
       INSERT INTO documents SELECT collection,id,body FROM visible WHERE json_type(body,'$.data')='object';
       `);
        }
        if (version === 0) this.db.exec("PRAGMA user_version=1");
      });
    } catch (error) {
      this.close();
      throw error;
    }
  }
  close() {
    this.confirmations.close();
    this.db.close();
  }
  private atomic<T>(run: () => T) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const value = run();
      this.db.exec("COMMIT");
      return value;
    } catch (error) {
      if (this.db.isTransaction) this.db.exec("ROLLBACK");
      throw error;
    }
  }
  rows(collection: string, fields: Filter = {}, options?: PageOptions) {
    const where = filter.parse(fields);
    const page = options && pageOptions.parse(options);
    const params: (number | string)[] = [collection];
    const conditions = ["collection=?"];
    for (const [field, value] of Object.entries(where)) {
      const path = "'$.data." + field + "'";
      const expr = "json_extract(body," + path + ")";
      const kind = "json_type(body," + path + ")";
      if (!this.indexed.has(field)) {
        const hash = createHash("sha256").update(field).digest("hex");
        this.db.exec(
          "CREATE INDEX IF NOT EXISTS drift_field_" +
            hash +
            " ON documents(collection," +
            expr +
            ",id)",
        );
        this.indexed.add(field);
      }
      if (value === null)
        conditions.push(expr + " IS NULL AND " + kind + "='null'");
      else {
        conditions.push(expr + "=?");
        params.push(typeof value === "boolean" ? Number(value) : value);
        if (typeof value === "boolean")
          conditions.push(kind + " IN ('true','false')");
        if (typeof value === "string") conditions.push(kind + "='text'");
        if (typeof value === "number")
          conditions.push(kind + " IN ('integer','real')");
      }
    }
    if (page?.after) {
      conditions.push("id>?");
      params.push(page.after.toLowerCase());
    }
    if (page) params.push((page.limit ?? 50) + 1);
    const sql =
      "SELECT body FROM documents WHERE " +
      conditions.join(" AND ") +
      " ORDER BY id" +
      (page ? " LIMIT ?" : "");
    return this.db
      .prepare(sql)
      .all(...params)
      .map((row) => {
        const write = decode(row["body"]);
        return { ...write.data, id: write.id };
      });
  }
  private project(
    name: string,
    id: string,
    write: Write | undefined,
    body?: string,
  ) {
    if (write?.data)
      this.prepare("INSERT OR REPLACE INTO documents VALUES(?,?,?)").run(
        name,
        id,
        body ?? JSON.stringify(write),
      );
    else
      this.prepare("DELETE FROM documents WHERE collection=? AND id=?").run(
        name,
        id,
      );
  }
  private refresh(touched: Map<string, TouchedRecord>) {
    const changed: Delta[] = [];
    for (const { name, id, visible } of touched.values()) {
      const old = this.prepare(
        "SELECT body FROM documents WHERE collection=? AND id=?",
      ).get(name, id);
      const before = old && decode(old["body"]);
      const after = visible?.write ?? this.get(name, id);
      if (before?.mutation === after?.mutation || (!before && !after?.data))
        continue;
      this.project(name, id, after, visible?.body);
      changed.push({ name, id, before, after });
    }
    return changed;
  }
  scope() {
    const value = this.prepare(
      "SELECT value FROM settings WHERE key='scope'",
    ).get()?.["value"];
    return typeof value === "string" ? value : undefined;
  }
  private pin(scope?: string) {
    if (!scope) return;
    const prior = this.scope();
    if (prior && prior !== scope) throw Error("Replication scope changed");
    if (!prior)
      this.prepare("INSERT INTO settings VALUES('scope',?)").run(scope);
  }
  get(collection: string, key: string): Write | undefined {
    const record = recordId.parse(key);
    const row =
      this.prepare(
        "SELECT body FROM pending WHERE collection=? AND id=? ORDER BY position DESC LIMIT 1",
      ).get(collection, record) ??
      this.prepare("SELECT body FROM heads WHERE collection=? AND id=?").get(
        collection,
        record,
      );
    return row && decode(row["body"]);
  }
  enqueue(
    collection: string,
    key: string | undefined,
    data: object | null,
    expected?: string | null,
  ) {
    return this.atomic(() => {
      const record = key === undefined ? randomUUID() : recordId.parse(key);
      const head = key === undefined ? undefined : this.get(collection, record);
      if (expected === null && head) throw Error("Record ID already used");
      if (typeof expected === "string" && head?.mutation !== expected)
        throw Error("Stale record version");
      if (
        data !== null &&
        ("id" in data ||
          "mutationId" in data ||
          "confirmed" in data ||
          Array.isArray(data))
      )
        throw TypeError(
          "Expected a plain document without id, mutationId or confirmed",
        );
      if (key !== undefined && expected !== null && !head?.data)
        throw Error("Record does not exist");
      checkValue(data);
      const write = mutation.parse({
        collection,
        id: record,
        mutation: randomUUID(),
        base: head?.mutation ?? null,
        data,
      });
      const body = JSON.stringify(write);
      if (Buffer.byteLength(body) > 60000)
        throw RangeError("Mutation exceeds 60000 bytes");
      this.prepare(
        "INSERT INTO pending(mutation,collection,id,body) VALUES(?,?,?,?)",
      ).run(write.mutation, collection, record, body);
      this.project(collection, record, write, body);
      return write;
    });
  }

  private checkpoint() {
    return checkpoint.parse(
      this.prepare("SELECT cursor,anchor FROM meta").get(),
    );
  }
  request(waitFor?: string, single = false) {
    const { cursor, anchor } = this.checkpoint();
    const writes: Write[] = [];
    if (!waitFor || BigInt(cursor) >= BigInt(waitFor)) {
      let bytes = 0;
      for (const row of this.prepare(
        "SELECT body FROM pending ORDER BY position LIMIT 32",
      ).iterate()) {
        const body = String(row["body"]);
        bytes += Buffer.byteLength(body);
        if (bytes > 500000) break;
        writes.push(decode(body));
        if (single) break;
      }
    }
    return { cursor, anchor, writes };
  }
  private record(result: Confirmation) {
    this.prepare("INSERT INTO receipts VALUES(?,?)").run(
      result.mutationId,
      JSON.stringify(result),
    );
  }
  reject(denied: string[]) {
    const results: Confirmation[] = [];
    const changed = this.atomic(() => {
      const touched = new Map<string, TouchedRecord>();
      for (const key of denied) {
        const root = this.prepare(
          "SELECT collection,id,position FROM pending WHERE mutation=?",
        ).get(key);
        if (!root) continue;
        const name = String(root["collection"]),
          id = String(root["id"]);
        touched.set(name + id, { name, id });
        const chain = this.prepare(
          "SELECT body,mutation FROM pending WHERE collection=? AND id=? AND position>=? ORDER BY position",
        ).all(name, id, Number(root["position"]));
        for (const item of chain) {
          const mutationId = String(item["mutation"]);
          const reason =
            key === mutationId ? "write_forbidden" : "dependency_rejected";
          this.prepare("INSERT INTO rejected VALUES(?,?,?)").run(
            mutationId,
            String(item["body"]),
            reason,
          );
          this.prepare("DELETE FROM pending WHERE mutation=?").run(mutationId);
          const confirmation: Confirmation = {
            mutationId,
            status: "rejected",
            reason,
            seq: null,
          };
          this.record(confirmation);
          results.push(confirmation);
        }
      }
      return this.refresh(touched);
    });
    this.confirmations.publish(results);
    return changed;
  }
  rejected() {
    return this.prepare("SELECT body,reason FROM rejected ORDER BY rowid")
      .all()
      .map((row) =>
        rejection.parse({ write: decode(row["body"]), reason: row["reason"] }),
      );
  }
  apply(input: unknown, waiting?: string, expected: readonly string[] = []) {
    const { events, more, through, scope, snapshot } = response.parse(input);
    const target = through ?? waiting;
    const last = events.at(-1)?.seq;
    const missing = new Set(expected);
    for (const event of events) missing.delete(event.mutation);
    if (
      expected.length &&
      (!target || !last || (BigInt(last) >= BigInt(target) && missing.size))
    ) {
      throw Error("Missing write acknowledgement");
    }
    if (target && (!last || (!more && BigInt(target) > BigInt(last))))
      throw Error("Incomplete replication feed");
    if (more && events.length !== 64) throw Error("Short page");
    if (!events.length) {
      this.pin(scope);
      return { changed: [], more, through, snapshot, missing: [...missing] };
    }
    const results: Confirmation[] = [];
    const changed = this.atomic(() => {
      this.pin(scope);
      const touched = new Map<string, TouchedRecord>();
      const consume = this.prepare("SELECT 1 FROM pending LIMIT 1").get()
        ? this.prepare("DELETE FROM pending WHERE mutation=? RETURNING body")
        : undefined;
      let { cursor, anchor } = this.checkpoint();
      for (const { seq, accepted, mutation: key, write } of events) {
        if (BigInt(seq) <= BigInt(cursor)) throw Error("Invalid feed order");
        if (write && (!accepted || write.mutation !== key))
          throw Error("Invalid event body");
        cursor = seq;
        anchor = key;
        const own = consume?.get(key);
        const local = own && decode(own["body"]);
        if (local) {
          if (write && !isDeepStrictEqual(write, local))
            throw Error("Mismatched write acknowledgement");
          touched.set(local.collection + local.id, {
            name: local.collection,
            id: local.id,
          });
          if (!accepted)
            this.prepare("INSERT INTO conflicts VALUES(?,?)").run(
              key,
              String(own?.["body"]),
            );
          const result: Confirmation = accepted
            ? { status: "accepted", mutationId: key, seq }
            : { status: "rejected", mutationId: key, seq, reason: "conflict" };
          this.record(result);
          results.push(result);
        }
        const head = write ?? local;
        if (accepted && head) {
          const body = JSON.stringify(head);
          this.prepare("INSERT OR REPLACE INTO heads VALUES(?,?,?)").run(
            head.collection,
            head.id,
            body,
          );
          const record: TouchedRecord = { name: head.collection, id: head.id };
          if (!consume) record.visible = { write: head, body };
          touched.set(head.collection + head.id, record);
        }
      }
      this.prepare("UPDATE meta SET cursor=?,anchor=?").run(cursor, anchor);
      return this.refresh(touched);
    });
    this.confirmations.publish(results);
    return { changed, more, through, snapshot, missing: [...missing] };
  }
  status() {
    return counts.parse(
      this.prepare(
        "SELECT cursor,(SELECT count(*) FROM pending) pending,(SELECT count(*) FROM conflicts) conflicts,(SELECT count(*) FROM rejected) rejected FROM meta",
      ).get(),
    );
  }
  conflicts(): Write[] {
    return this.db
      .prepare("SELECT body FROM conflicts ORDER BY rowid")
      .all()
      .map((r) => decode(r["body"]));
  }
  dismiss(key: string) {
    this.db.prepare("DELETE FROM conflicts WHERE mutation=?").run(key);
    this.prepare("DELETE FROM rejected WHERE mutation=?").run(key);
  }
}
