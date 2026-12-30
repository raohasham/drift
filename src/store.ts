import { DatabaseSync, type StatementSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import { mutation, response, checkValue, type Write } from "./protocol.js";

export class Store {
  private db: DatabaseSync;
  private readonly statements = new Map<string, StatementSync>();
  private prepare(sql: string) {
    let statement = this.statements.get(sql);
    if (!statement) {
      statement = this.db.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }
  constructor(file: string, app: string) {
    this.db = new DatabaseSync(file);
    try {
      this.db.exec(`
 PRAGMA busy_timeout=250;
 PRAGMA locking_mode=EXCLUSIVE;
 PRAGMA journal_mode=WAL;
 PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS meta(singleton INTEGER PRIMARY KEY CHECK(singleton=1),app TEXT,cursor TEXT);
 CREATE TABLE IF NOT EXISTS heads(collection TEXT,id TEXT,body TEXT,PRIMARY KEY(collection,id));
 CREATE TABLE IF NOT EXISTS pending(position INTEGER PRIMARY KEY,mutation TEXT UNIQUE,collection TEXT,id TEXT,body TEXT);
 CREATE INDEX IF NOT EXISTS pending_record ON pending(collection,id,position);
 CREATE TABLE IF NOT EXISTS conflicts(mutation TEXT PRIMARY KEY,body TEXT);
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
      this.db
        .prepare(
          "INSERT OR IGNORE INTO meta(singleton,app,cursor) VALUES(1,?,?)",
        )
        .run(app, "0");
      if (this.db.prepare("SELECT app FROM meta").get()?.app !== app)
        throw Error("SQLite file belongs to another app");
    } catch (error) {
      this.close();
      throw error;
    }
  }
  close() {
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
  rows(collection: string) {
    return this.db
      .prepare("SELECT body FROM visible WHERE collection=? ORDER BY id")
      .all(collection)
      .flatMap((row) => {
        const write: Write = JSON.parse(String(row.body));
        return write.data ? [{ ...write.data, id: write.id }] : [];
      });
  }
  get(collection: string, record: string): Write | undefined {
    const row =
      this.prepare(
        "SELECT body FROM pending WHERE collection=? AND id=? ORDER BY position DESC LIMIT 1",
      ).get(collection, record) ??
      this.prepare("SELECT body FROM heads WHERE collection=? AND id=?").get(
        collection,
        record,
      );
    return row && JSON.parse(String(row.body));
  }
  enqueue(collection: string, key: string | undefined, data: object | null) {
    return this.atomic(() => {
      const record = key ?? randomUUID();
      const head = key === undefined ? undefined : this.get(collection, record);
      if (key !== undefined && !head?.data)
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
      return write;
    });
  }

  private checkpoint() {
    return this.prepare("SELECT cursor,anchor FROM meta").get() as {
      cursor: string;
      anchor: string | null;
    };
  }
  request(waitFor?: string) {
    const { cursor, anchor } = this.checkpoint();
    const writes: Write[] = [];
    if (!waitFor || BigInt(cursor) >= BigInt(waitFor)) {
      let bytes = 0;
      for (const row of this.prepare(
        "SELECT body FROM pending ORDER BY position LIMIT 32",
      ).iterate()) {
        const body = String(row.body);
        bytes += Buffer.byteLength(body);
        if (bytes > 500000) break;
        writes.push(JSON.parse(body));
      }
    }
    return { cursor, anchor, writes };
  }
  apply(input: unknown, waiting?: string) {
    const { events, more, through } = response.parse(input);
    const changed = new Set<string>();
    const target = through ?? waiting;
    const last = events.at(-1)?.seq;
    if (target && (!last || (!more && BigInt(target) > BigInt(last))))
      throw Error("Incomplete replication feed");
    if (more && events.length !== 64) throw Error("Short page");
    if (!events.length) {
      if (more || through) throw Error("Missing replication events");
      return { changed, more, through };
    }
    return this.atomic(() => {
      let { cursor, anchor } = this.checkpoint();
      for (const event of events) {
        const { seq, accepted, mutation: key, write } = event;
        if (BigInt(seq) <= BigInt(cursor)) throw Error("Invalid feed order");
        if (write && (!accepted || write.mutation !== key))
          throw Error("Invalid event body");
        cursor = seq;
        anchor = key;
        const own = this.prepare(
          "DELETE FROM pending WHERE mutation=? RETURNING body,collection",
        ).get(key);
        if (own) {
          changed.add(String(own.collection));
          if (!accepted)
            this.prepare("INSERT INTO conflicts VALUES(?,?)").run(
              key,
              own.body,
            );
        }
        if (accepted && (write || own)) {
          const head: Write = write ?? JSON.parse(String(own?.body));
          this.prepare("INSERT OR REPLACE INTO heads VALUES(?,?,?)").run(
            head.collection,
            head.id,
            JSON.stringify(head),
          );
          changed.add(head.collection);
        }
      }
      this.prepare("UPDATE meta SET cursor=?,anchor=?").run(cursor, anchor);
      return { changed, more, through };
    });
  }
  status() {
    return this.prepare(
      "SELECT cursor,(SELECT count(*) FROM pending) pending,(SELECT count(*) FROM conflicts) conflicts FROM meta",
    ).get() as { cursor: string; pending: number; conflicts: number };
  }
  conflicts(): Write[] {
    return this.db
      .prepare("SELECT body FROM conflicts ORDER BY rowid")
      .all()
      .map((r) => JSON.parse(String(r.body)));
  }
  dismiss(key: string) {
    this.db.prepare("DELETE FROM conflicts WHERE mutation=?").run(key);
  }
}
