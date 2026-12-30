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
  return { url: url.replace(/\/$/, "") + "/v2/" + app, token };
}

export async function connect<S extends Schema = Record<string, Document>>(
  app: string,
  options: Options = {},
) {
  const settings = connectionOptions.parse(options);
  const remote = endpoint(app, settings);
  const store = new Store(settings.file ?? app + ".sqlite", app);
  const listeners = new Map<string, Set<() => void>>();
  const dirty = new Set<string>();
  let notifying = false;
  function notify(names: Set<string>) {
    for (const name of names) dirty.add(name);
    if (notifying) return;
    notifying = true;
    try {
      while (dirty.size) {
        const batch = Array.from(dirty);
        dirty.clear();
        for (const name of batch) {
          const set = listeners.get(name);
          if (!set) continue;
          for (const emit of [...set]) {
            if (!set.has(emit)) continue;
            try {
              emit();
            } catch (error) {
              process.emitWarning(String(error));
            }
          }
        }
      }
    } finally {
      notifying = false;
    }
  }
  let link: Replication | undefined;
  try {
    if (remote) link = new Replication(store, remote.url, remote.token, notify);
  } catch (error) {
    store.close();
    throw error;
  }

  function collection(name: string): Collection<Document> {
    function save(
      key: string | undefined,
      data: Document | null,
      expected?: string | null,
    ) {
      const write = store.enqueue(name, key, data, expected);
      link?.sync();
      notify(new Set([name]));
      return { ...write.data, id: write.id };
    }
    function read(id: string) {
      const write = store.get(name, id);
      if (!write?.data) return undefined;
      return { row: { ...write.data, id: write.id }, version: write.mutation };
    }
    return {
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
        save(id, data);
      },
      async delete(id) {
        if (!id) throw TypeError("Expected ID");
        save(id, null);
      },
      async compareAndSet(id, version, data) {
        if (!id || data === undefined)
          throw TypeError("Expected ID and document or null");
        save(id, data, z.uuidv4().parse(version));
      },
      async get(id) {
        return read(id)?.row;
      },
      async read(id) {
        return read(id);
      },
      async all() {
        return store.rows(name);
      },
      subscribe(listener) {
        const set = listeners.get(name) ?? new Set<() => void>();
        listeners.set(name, set);
        const emit = () => listener(store.rows(name));
        set.add(emit);
        const stop = () => {
          set.delete(emit);
          if (!set.size && listeners.get(name) === set) listeners.delete(name);
        };
        try {
          emit();
        } catch (error) {
          stop();
          throw error;
        }
        return stop;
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
    pending: () => store.request().writes,
    conflicts: () => store.conflicts(),
    dismiss: (id) => store.dismiss(id),
    close() {
      if (closed) return;
      closed = true;
      link?.close();
      for (const set of listeners.values()) set.clear();
      listeners.clear();
      store.close();
    },
  };
  return expose<S, Controls>(control, collection);
}
