import { Worker } from "node:worker_threads";
import type { Collection, Options, connect } from "./index.js";
import { checkValue } from "./protocol.js";

type Controls = Awaited<ReturnType<typeof connect>>["$drift"];
type AsyncControls = {
  [K in keyof Controls]: (
    ...args: Parameters<Controls[K]>
  ) => Promise<ReturnType<Controls[K]>>;
};
type Pending = {
  resolve: (result: unknown) => void;
  reject: (error: Error) => void;
};
export type Command = {
  seq: number;
  name: string;
  operation: string;
  args: unknown[];
};
type Reply = {
  seq: number;
  result?: unknown;
  error?: Error;
  snapshot?: unknown[];
};

export async function connectWorker<
  S extends Record<string, object> = Record<string, Record<string, unknown>>,
>(app: string, options: Options = {}) {
  const worker = new Worker(new URL("./worker.js", import.meta.url), {
    workerData: { app, options },
    execArgv: [],
  });
  let seq = 0;
  let failure: Error | undefined;
  const requests = new Map<number, Pending>();
  const subscribers = new Map<number, (rows: unknown[]) => void>();
  function fail(error: Error) {
    failure = error;
    for (const request of requests.values()) request.reject(error);
    requests.clear();
    subscribers.clear();
  }
  worker.on("error", fail);
  worker.on("exit", (code) =>
    fail(failure ?? Error("Drift worker exited with code " + code)),
  );
  worker.on("message", ({ seq, result, error, snapshot }: Reply) => {
    if (snapshot) {
      try {
        subscribers.get(seq)?.(snapshot);
      } catch (error) {
        process.emitWarning(String(error));
      }
      return;
    }
    const pending = requests.get(seq);
    requests.delete(seq);
    if (error) pending?.reject(error);
    else pending?.resolve(result);
  });
  function call(
    name: string,
    operation: string,
    args: unknown[] = [],
    id = ++seq,
  ) {
    return new Promise<unknown>((resolve, reject) => {
      if (failure) return reject(failure);
      if (
        requests.size >= 1024 &&
        operation !== "close" &&
        operation !== "unsubscribe"
      )
        return reject(Error("Too many pending worker operations"));
      if (operation === "insert" || operation === "replace")
        checkValue(args.at(-1));
      worker.postMessage({ seq: id, name, operation, args } satisfies Command);
      requests.set(id, { resolve, reject });
    });
  }
  let closing: Promise<void> | undefined;
  const controls = {
    status: () => call("$drift", "status"),
    pending: () => call("$drift", "pending"),
    conflicts: () => call("$drift", "conflicts"),
    dismiss: (id: string) => call("$drift", "dismiss", [id]),
    close() {
      if (!closing) {
        closing = call("$drift", "close")
          .finally(() => worker.terminate())
          .then(() => {});
        failure = Error("Drift worker closed");
        subscribers.clear();
      }
      return closing;
    },
  };
  try {
    await controls.status();
  } catch (error) {
    await worker.terminate();
    throw error;
  }
  return new Proxy(
    { $drift: controls },
    {
      get(target, name) {
        if (name === "$drift") return target.$drift;
        if (
          typeof name !== "string" ||
          name === "then" ||
          !/^\w{1,64}$/.test(name)
        )
          return;
        return {
          insert: (data: object) => call(name, "insert", [data]),
          replace: (id: string, data: object) =>
            call(name, "replace", [id, data]),
          delete: (id: string) => call(name, "delete", [id]),
          get: (id: string) => call(name, "get", [id]),
          all: () => call(name, "all"),
          subscribe(listener: (rows: unknown[]) => void) {
            if (failure) throw failure;
            const id = ++seq;
            subscribers.set(id, listener);
            void call(name, "subscribe", [], id).catch((error) => {
              subscribers.delete(id);
              process.emitWarning(String(error));
            });
            return () => {
              if (subscribers.delete(id))
                void call(name, "unsubscribe", [id]).catch((error) =>
                  process.emitWarning(String(error)),
                );
            };
          },
        };
      },
    },
  ) as unknown as { $drift: AsyncControls } & {
    [K in keyof S]: Collection<S[K]>;
  };
}
