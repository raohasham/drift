import { backup, DatabaseSync } from "node:sqlite";
import { chmodSync, existsSync, linkSync, mkdtempSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { z } from "zod";
import { mutation, sequence } from "./protocol.js";
import { receipt } from "./results.js";

const metadata = z.object({
  app: z.string().min(1),
  cursor: sequence,
  anchor: z.uuidv4().nullable(),
  pending: z.int().nonnegative(),
  conflicts: z.int().nonnegative(),
  rejected: z.int().nonnegative(),
  documents: z.int().nonnegative(),
  receipts: z.int().nonnegative(),
});

function validate(db: DatabaseSync) {
  db.exec("PRAGMA trusted_schema=OFF; BEGIN");
  try {
    const checks = db.prepare("PRAGMA integrity_check").all();
    if (checks.length !== 1 || checks[0]?.["integrity_check"] !== "ok")
      throw Error("SQLite integrity check failed");
    const report = metadata.parse(
      db
        .prepare(
          `SELECT app,cursor,anchor,
 (SELECT count(*) FROM pending) pending,
 (SELECT count(*) FROM rejected) rejected,
 (SELECT count(*) FROM conflicts) conflicts,
 (SELECT count(*) FROM documents) documents,
 (SELECT count(*) FROM receipts) receipts FROM meta WHERE singleton=1`,
        )
        .get(),
    );
    for (const row of db
      .prepare(
        `SELECT collection,id,mutation,body FROM pending
 UNION ALL SELECT collection,id,NULL,body FROM heads
 UNION ALL SELECT NULL,NULL,mutation,body FROM conflicts
 UNION ALL SELECT NULL,NULL,mutation,body FROM rejected`,
      )
      .iterate()) {
      const body = mutation.parse(JSON.parse(String(row["body"])));
      if (
        (row["collection"] !== null &&
          (row["collection"] !== body.collection || row["id"] !== body.id)) ||
        (row["mutation"] !== null && row["mutation"] !== body.mutation)
      )
        throw Error("Stored mutation identity mismatch");
    }
    for (const row of db
      .prepare("SELECT mutation,result FROM receipts")
      .iterate()) {
      const result = receipt.parse(JSON.parse(String(row["result"])));
      if (result.status === "timeout" || result.mutationId !== row["mutation"])
        throw Error("Invalid durable receipt");
    }
    if (
      db
        .prepare("SELECT 1 FROM pending JOIN receipts USING(mutation) LIMIT 1")
        .get()
    )
      throw Error("Pending write already has a receipt");
    const mismatch = db
      .prepare(
        `WITH projected AS (
 SELECT collection,id,body FROM visible WHERE json_type(body,'$.data')='object'
 )
 SELECT 1 FROM projected p LEFT JOIN documents d USING(collection,id) WHERE p.body IS NOT d.body
 UNION ALL SELECT 1 FROM documents d LEFT JOIN projected p USING(collection,id) WHERE p.id IS NULL LIMIT 1`,
      )
      .get();
    if (mismatch) throw Error("Local document projection mismatch");
    return report;
  } finally {
    db.exec("ROLLBACK");
  }
}

export function inspectFile(file: string) {
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    return validate(db);
  } finally {
    db.close();
  }
}

export async function copyVerifiedFile(source: string, destination: string) {
  if (
    ["", "-wal", "-shm", "-journal"].some((suffix) =>
      existsSync(destination + suffix),
    )
  )
    throw Error("Destination or SQLite sidecar already exists");
  const temporary = mkdtempSync(join(dirname(destination), ".drift-copy-"));
  const output = join(temporary, "verified.sqlite");
  try {
    const db = new DatabaseSync(source, { readOnly: true });
    try {
      await backup(db, output);
    } finally {
      db.close();
    }
    chmodSync(output, 0o600);
    const report = inspectFile(output);
    linkSync(output, destination);
    return report;
  } finally {
    rmSync(temporary, { recursive: true, force: true });
  }
}
