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
    case "subscribe":
      subscriptions.set(
        seq,
        table.subscribe((snapshot) =>
          port.postMessage({ kind: "snapshot", seq, snapshot }),
        ),
      );
      return;
    case "insert":
      return table.insert(cmd.data);
    case "create":
      return table.create(cmd.id, cmd.data);
    case "replace":
      return table.replace(cmd.id, cmd.data);
    case "compareAndSet":
      return table.compareAndSet(cmd.id, cmd.version, cmd.data);
    case "delete":
      return table.delete(cmd.id);
    case "get":
      return table.get(cmd.id);
    case "read":
      return table.read(cmd.id);
    case "all":
      return table.all();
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
