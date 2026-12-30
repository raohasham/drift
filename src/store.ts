import { DatabaseSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import { z } from "zod";

const id = z.uuid();
const sequence = z.string().regex(/^\d+$/);
const mutation = z.object({
  collection: z.string().regex(/^\w{1,64}$/),
  id,
  mutation: id,
  base: id.nullable(),
  data: z.record(z.string(), z.json()).nullable(),
});
const page = z
  .array(z.object({ seq: sequence, accepted: z.boolean(), write: mutation }))
  .max(16);
type Write = z.infer<typeof mutation>;

export class Store {
  private db: DatabaseSync;
  constructor(file: string, app: string) {
    this.db = new DatabaseSync(file);
    try {
      this.db.exec(`
 PRAGMA busy_timeout=5000;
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
      this.db.prepare("INSERT OR IGNORE INTO meta VALUES(1,?,?)").run(app, "0");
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
      this.db.exec("ROLLBACK");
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
  enqueue(collection: string, key: string | undefined, data: object | null) {
    return this.atomic(() => {
      const record = key ?? randomUUID();
      const row = this.db
        .prepare("SELECT body FROM visible WHERE collection=? AND id=?")
        .get(collection, record);
      const head: Write | undefined = row && JSON.parse(String(row.body));
      if (key !== undefined && !head?.data)
        throw Error("Record does not exist");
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
      this.db
        .prepare(
          "INSERT INTO pending(mutation,collection,id,body) VALUES(?,?,?,?)",
        )
        .run(write.mutation, collection, record, body);
      return record;
    });
  }
  request() {
    const row = this.db
      .prepare("SELECT body FROM pending ORDER BY position LIMIT 1")
      .get();
    return {
      cursor: String(this.db.prepare("SELECT cursor FROM meta").get()?.cursor),
      write: row ? JSON.parse(String(row.body)) : null,
    };
  }
  apply(input: unknown) {
    const events = page.parse(input);
    return this.atomic(() => {
      let cursor = this.request().cursor;
      const changed = new Set<string>();
      for (const { seq, write, accepted } of events) {
        if (BigInt(seq) <= BigInt(cursor)) throw Error("Invalid feed order");
        cursor = seq;
        const own = this.db
          .prepare("DELETE FROM pending WHERE mutation=?")
          .run(write.mutation).changes;
        if (accepted)
          this.db
            .prepare("INSERT OR REPLACE INTO heads VALUES(?,?,?)")
            .run(write.collection, write.id, JSON.stringify(write));
        else if (own)
          this.db
            .prepare("INSERT INTO conflicts VALUES(?,?)")
            .run(write.mutation, JSON.stringify(write));
        if (accepted || own) changed.add(write.collection);
      }
      if (events.length)
        this.db.prepare("UPDATE meta SET cursor=?").run(cursor);
      return changed;
    });
  }
  status() {
    return this.db
      .prepare(
        "SELECT cursor,(SELECT count(*) FROM pending) pending,(SELECT count(*) FROM conflicts) conflicts FROM meta",
      )
      .get() as { cursor: string; pending: number; conflicts: number };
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
