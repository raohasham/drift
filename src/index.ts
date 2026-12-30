import { Store } from "./store.js";
import { Replication } from "./replication.js";

type Row<T> = T & { id: string };
export interface Collection<T> {
  insert(data: T): Promise<Row<T>>;
  replace(id: string, data: T): Promise<void>;
  delete(id: string): Promise<void>;
  all(): Promise<Row<T>[]>;
  subscribe(listener: (rows: Row<T>[]) => void): () => void;
}
type Options = { file?: string; url?: string; token?: string };
export async function connect<
  S extends Record<string, object> = Record<string, Record<string, unknown>>,
>(app: string, options: Options = {}) {
  if (!/^[\w-]{1,64}$/.test(app)) throw Error("Invalid app name");
  const url = options.url ?? process.env.DRIFT_URL;
  const token = options.token ?? process.env.DRIFT_TOKEN;
  if (url) {
    const endpoint = new URL(url);
    if (
      !token ||
      !/^[!-~]{32,}$/.test(token) ||
      endpoint.username ||
      endpoint.password ||
      endpoint.search ||
      endpoint.hash ||
      !(
        endpoint.protocol === "wss:" ||
        (endpoint.protocol === "ws:" &&
          ["127.0.0.1", "localhost", "[::1]"].includes(endpoint.hostname))
      )
    )
      throw Error("Use a secure WebSocket endpoint and a valid token");
  }
  const store = new Store(options.file ?? app + ".sqlite", app);
  const listeners = new Map<string, Set<() => void>>();
  function notify(names: Set<string>) {
    for (const name of names)
      for (const emit of [...(listeners.get(name) ?? [])]) {
        try {
          emit();
        } catch (error) {
          process.emitWarning(String(error));
        }
      }
  }
  const link = url
    ? new Replication(
        store,
        url.replace(/\/$/, "") + "/v1/" + app,
        token!,
        notify,
      )
    : undefined;
  function collection<T extends object>(name: string): Collection<T> {
    const rows = () => store.rows(name) as Row<T>[];
    function save(key: string | undefined, data: T | null) {
      if (
        data !== null &&
        ("id" in data ||
          Array.isArray(data) ||
          Object.getPrototypeOf(data) !== Object.prototype)
      )
        throw Error("Expected a plain object without id");
      const id = store.enqueue(name, key, data);
      link?.sync();
      notify(new Set([name]));
      return id;
    }
    return {
      async insert(data) {
        if (!data) throw TypeError();
        return { ...structuredClone(data), id: save(undefined, data) };
      },
      async replace(id, data) {
        if (!id || !data) throw TypeError();
        save(id, data);
      },
      async delete(id) {
        if (!id) throw TypeError();
        save(id, null);
      },
      async all() {
        return rows();
      },
      subscribe(listener) {
        const set = listeners.get(name) ?? new Set();
        listeners.set(name, set);
        const emit = () => listener(rows());
        set.add(emit);
        try {
          emit();
        } catch (error) {
          set.delete(emit);
          throw error;
        }
        return () => {
          set.delete(emit);
        };
      },
    };
  }
  let closed = false;
  const control = {
    status: () => ({
      ...store.status(),
      state: link?.state ?? "local",
      error: link?.error,
    }),
    conflicts: () => store.conflicts(),
    dismiss: (id: string) => store.dismiss(id),
    close() {
      if (closed) return;
      closed = true;
      link?.close();
      listeners.clear();
      store.close();
    },
  };
  return new Proxy(
    { $drift: control },
    {
      get(target, name) {
        if (name === "$drift") return target.$drift;
        if (
          typeof name === "string" &&
          name !== "then" &&
          /^\w{1,64}$/.test(name)
        )
          return collection(name);
      },
    },
  ) as { $drift: typeof control } & { [K in keyof S]: Collection<S[K]> };
}
export const drift = { connect };
export { monitor } from "./debug.js";
