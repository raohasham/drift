import { withHandle, receipt, rejection } from "./results.js";
import { filter, type Filter } from "./query.js";
import { saved, page } from "./rpc.js";
import type { Change, Query } from "./api.js";
import { Worker } from "node:worker_threads";
import { z } from "zod";
import {
  expose,
  status,
  edits,
  type Collection,
  type AsyncControls,
  type Document,
  type Options,
  type Row,
  type Schema,
} from "./api.js";
import { checkValue } from "./protocol.js";
import {
  command,
  reply,
  row,
  versioned,
  type Command,
  initialization,
} from "./rpc.js";

type Pending = {
  resolve: (result: unknown) => void;
  reject: (error: Error) => void;
};

export async function connectWorker<
  S extends Schema = Record<string, Document>,
>(app: string, options: Options = {}) {
  const worker = new Worker(new URL("./worker.js", import.meta.url), {
    workerData: initialization.parse({ app, options }),
    execArgv: [],
  });
  let seq = 0;
  let failure: Error | undefined;
  const requests = new Map<number, Pending>();
  const subscribers = new Map<number, (rows: Row<Document>[]) => void>();
  const changes = new Map<number, (change: Change<Document>) => void>();
  function fail(error: Error) {
    failure = error;
    for (const request of requests.values()) request.reject(error);
    requests.clear();
    subscribers.clear();
    changes.clear();
  }
  worker.on("error", fail);
  worker.on("exit", (code) =>
    fail(failure ?? Error("Drift worker exited with code " + code)),
  );
  worker.on("message", (raw: unknown) => {
    const parsed = reply.safeParse(raw);
    if (!parsed.success) {
      fail(Error("Invalid worker response"));
      void worker.terminate();
      return;
    }
    const message = parsed.data;
    if (message.kind === "change") {
      try {
        changes.get(message.seq)?.(message.change);
      } catch (error) {
        process.emitWarning(String(error));
      }
      return;
    }
    if (message.kind === "snapshot") {
      try {
        subscribers.get(message.seq)?.(message.snapshot);
      } catch (error) {
        process.emitWarning(String(error));
      }
      return;
    }
    const pending = requests.get(message.seq);
    requests.delete(message.seq);
    if (message.kind === "error") pending?.reject(Error(message.message));
    else pending?.resolve(message.result);
  });
  function call<T>(operation: Command, schema: z.ZodType<T>, id = ++seq) {
    return new Promise<T>((resolve, reject) => {
      if (failure) return reject(failure);
      if (
        requests.size >= 1024 &&
        operation.op !== "close" &&
        operation.op !== "unsubscribe"
      )
        return reject(Error("Too many pending worker operations"));
      if ("data" in operation) checkValue(operation.data);
      worker.postMessage({ seq: id, command: command.parse(operation) });
      requests.set(id, {
        reject,
        resolve(value) {
          const parsed = schema.safeParse(value);
          if (!parsed.success)
            reject(Error("Invalid result for " + operation.op));
          else resolve(parsed.data);
        },
      });
    });
  }
  let closing: Promise<void> | undefined;
  const done = z.void();
  const controls: AsyncControls = {
    confirm: (id, timeoutMs) => call({ op: "confirm", id, timeoutMs }, receipt),
    rejected: () => call({ op: "rejected" }, rejection.array()),
    status: () => call({ op: "status" }, status),
    conflicts: () => call({ op: "conflicts" }, edits),
    pending: () => call({ op: "pending" }, edits),
    dismiss: (id) => call({ op: "dismiss", id }, done),
    close() {
      if (!closing) {
        closing = call({ op: "close" }, done).finally(() => worker.terminate());
        failure = Error("Drift worker closed");
        subscribers.clear();
        changes.clear();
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
  function collection(name: string): Collection<Document> {
    function stop(key: number) {
      if (subscribers.delete(key) || changes.delete(key))
        void call({ op: "unsubscribe", key }, done).catch((error) =>
          process.emitWarning(String(error)),
        );
    }
    function listen(key: number, operation: Command) {
      void call(operation, done, key).catch((error) => {
        subscribers.delete(key);
        changes.delete(key);
        process.emitWarning(String(error));
      });
      return () => stop(key);
    }
    function query(where: Filter): Query<Document> {
      return {
        all: () => call({ op: "all", name, where }, row.array()),
        page: (options = {}) =>
          call({ op: "page", name, where, options }, page),
        subscribe(listener) {
          if (failure) throw failure;
          const key = ++seq;
          subscribers.set(key, listener);
          return listen(key, { op: "subscribe", name, where });
        },
        onChange(listener) {
          if (failure) throw failure;
          const key = ++seq;
          changes.set(key, listener);
          return listen(key, { op: "onChange", name, where });
        },
      };
    }
    const handle = (mutationId: string) =>
      withHandle({}, mutationId, controls.confirm);
    const result = ({ value, mutationId }: z.infer<typeof saved>) =>
      withHandle<Row<Document>>(value, mutationId, controls.confirm);
    return {
      ...query({}),
      where: (fields) => query(filter.parse(fields)),
      insert: (data) => call({ op: "insert", name, data }, saved).then(result),
      create: (id, data) =>
        call({ op: "create", name, id, data }, saved).then(result),
      replace: (id, data) =>
        call({ op: "replace", name, id, data }, z.uuidv4()).then(handle),
      compareAndSet: (id, version, data) =>
        call({ op: "compareAndSet", name, id, version, data }, z.uuidv4()).then(
          handle,
        ),
      delete: (id) => call({ op: "delete", name, id }, z.uuidv4()).then(handle),
      get: (id) => call({ op: "get", name, id }, row.optional()),
      read: (id) => call({ op: "read", name, id }, versioned.optional()),
    };
  }
  return expose<S, AsyncControls>(controls, collection);
}
