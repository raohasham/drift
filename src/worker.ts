import { parentPort, workerData } from "node:worker_threads";
import { connect } from "./index.js";
import { initialization, envelope, type Command } from "./rpc.js";

if (!parentPort) throw Error("Drift worker requires a parent port");
const port = parentPort;
const { app, options } = initialization.parse(workerData);
const db = await connect(app, options);
const subscriptions = new Map<number, () => void>();
async function execute(seq: number, cmd: Command) {
  const control = db.$drift;
  switch (cmd.op) {
    case "confirm":
      return control.confirm(cmd.id, cmd.timeoutMs);
    case "rejected":
      return control.rejected();
    case "status":
      return control.status();
    case "pending":
      return control.pending();
    case "conflicts":
      return control.conflicts();
    case "dismiss":
      return control.dismiss(cmd.id);
    case "close":
      return control.close();
    case "unsubscribe":
      subscriptions.get(cmd.key)?.();
      subscriptions.delete(cmd.key);
      return;
  }
  const table = db[cmd.name];
  if (!table) throw Error("Invalid collection");
  switch (cmd.op) {
    case "page":
      return table.where(cmd.where).page(cmd.options);
    case "onChange":
      subscriptions.set(
        seq,
        table
          .where(cmd.where)
          .onChange((change) =>
            port.postMessage({ kind: "change", seq, change }),
          ),
      );
      return;
    case "subscribe":
      subscriptions.set(
        seq,
        table
          .where(cmd.where)
          .subscribe((snapshot) =>
            port.postMessage({ kind: "snapshot", seq, snapshot }),
          ),
      );
      return;
    case "insert":
      return table
        .insert(cmd.data)
        .then((value) => ({ value, mutationId: value.mutationId }));
    case "create":
      return table
        .create(cmd.id, cmd.data)
        .then((value) => ({ value, mutationId: value.mutationId }));
    case "replace":
      return table.replace(cmd.id, cmd.data).then((value) => value.mutationId);
    case "compareAndSet":
      return table
        .compareAndSet(cmd.id, cmd.version, cmd.data)
        .then((value) => value.mutationId);
    case "delete":
      return table.delete(cmd.id).then((value) => value.mutationId);
    case "get":
      return table.get(cmd.id);
    case "read":
      return table.read(cmd.id);
    case "all":
      return table.where(cmd.where).all();
  }
}
port.on("message", async (raw: unknown) => {
  const { seq, command } = envelope.parse(raw);
  try {
    const result = await execute(seq, command);
    port.postMessage({ kind: "result", seq, result });
  } catch (error) {
    port.postMessage({
      kind: "error",
      seq,
      message:
        error instanceof Error ? error.message : "Worker operation failed",
    });
  }
});
