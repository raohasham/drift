import { withHandle } from "./results.js";
import { Subscriptions, filter, type Filter } from "./query.js";
import type { Query, Row } from "./api.js";
export type { Receipt, Handle } from "./results.js";
export type { Change, Page, Query, Criteria } from "./api.js";
export type { PageOptions } from "./query.js";
import { z } from "zod";
import { connectWorker } from "./worker-client.js";
import { Store } from "./store.js";
import { Replication } from "./replication.js";
import {
  expose,
  options as connectionOptions,
  type Options,
  type Controls,
  type Schema,
  type Document,
  type Collection,
} from "./api.js";

export type { Options, Collection, Versioned, Row, Status } from "./api.js";
export { connectWorker };
export { monitor } from "./debug.js";
export const drift = { connect, connectWorker };

function endpoint(app: string, options: Options) {
  if (!/^[\w-]{1,64}$/.test(app)) throw Error("Invalid app name");
  const url = options.url ?? process.env["DRIFT_URL"];
  const token = options.token ?? process.env["DRIFT_TOKEN"];
  if (!url) return undefined;
  const parsed = new URL(url);
  const local = ["127.0.0.1", "localhost", "[::1]"].includes(parsed.hostname);
  if (
    !token ||
    !/^[!-~]{32,256}$/.test(token) ||
    parsed.username ||
    parsed.password ||
    parsed.search ||
    parsed.hash ||
    !(parsed.protocol === "wss:" || (parsed.protocol === "ws:" && local))
  )
    throw Error("Use a secure WebSocket endpoint and a valid token");
  return { url: url.replace(/\/$/, "") + "/v3/" + app, token };
}

export async function connect<S extends Schema = Record<string, Document>>(
  app: string,
  options: Options = {},
) {
  const settings = connectionOptions.parse(options);
  const remote = endpoint(app, settings);
  const store = new Store(
    settings.file ?? app + ".sqlite",
    app,
    settings.identity,
    settings.maxLocalBytes,
  );
  const subscriptions = new Subscriptions();
  const confirm = (id: string, timeoutMs?: number) =>
    store.confirmations.wait(id, timeoutMs);
  let link: Replication | undefined;
  try {
    if (remote)
      link = new Replication(
        store,
        remote.url,
        remote.token,
        subscriptions.notify,
        settings.collections,
      );
  } catch (error) {
    store.close();
    throw error;
  }

  function collection(name: string): Collection<Document> {
    function query(where: Filter): Query<Document> {
      return {
        async all() {
          return store.rows(name, where);
        },
        async page(options = {}) {
          const rows = store.rows(name, where, options);
          const more = rows.length > (options.limit ?? 50);
          if (more) rows.pop();
          return { rows, next: more ? (rows.at(-1)?.id ?? null) : null };
        },
        subscribe(listener) {
          return subscriptions.subscribe(
            name,
            where,
            store.rows(name, where),
            listener,
          );
        },
        onChange(listener) {
          return subscriptions.onChange(name, where, listener);
        },
      };
    }
    function save(
      key: string | undefined,
      data: Document | null,
      expected?: string | null,
    ) {
      const before = key ? store.get(name, key) : undefined;
      const write = store.enqueue(name, key, data, expected);
      link?.sync();
      subscriptions.notify([{ name, id: write.id, before, after: write }]);
      return withHandle<Row<Document>>(
        { ...write.data, id: write.id },
        write.mutation,
        confirm,
      );
    }
    function read(id: string) {
      const write = store.get(name, id);
      if (!write?.data) return undefined;
      return { row: { ...write.data, id: write.id }, version: write.mutation };
    }
    return {
      ...query({}),
      where(fields) {
        return query(filter.parse(fields));
      },
      async insert(data) {
        if (!data) throw TypeError("Expected document");
        return save(undefined, data);
      },
      async create(id, data) {
        if (!id || !data) throw TypeError("Expected ID and document");
        return save(id, data, null);
      },
      async replace(id, data) {
        if (!id || !data) throw TypeError("Expected ID and document");
        return save(id, data);
      },
      async delete(id) {
        if (!id) throw TypeError("Expected ID");
        return save(id, null);
      },
      async compareAndSet(id, version, data) {
        if (!id || data === undefined)
          throw TypeError("Expected ID and document or null");
        return save(id, data, z.uuidv4().parse(version));
      },
      async get(id) {
        return read(id)?.row;
      },
      async read(id) {
        return read(id);
      },
    };
  }
  let closed = false;
  const control: Controls = {
    status: () => ({
      ...store.status(),
      state: link?.state ?? "local",
      error: link?.error,
    }),
    confirm,
    rejected: () => store.rejected(),
    pending: () => store.request().writes,
    conflicts: () => store.conflicts(),
    dismiss: (id) => store.dismiss(id),
    close() {
      if (closed) return;
      closed = true;
      link?.close();
      subscriptions.close();
      store.close();
    },
  };
  return expose<S, Controls>(control, collection);
}
export { dashboard } from "./dashboard.js";
export { inspectFile, copyVerifiedFile } from "./maintenance.js";
