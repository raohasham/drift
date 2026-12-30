import { parentPort, workerData } from "node:worker_threads";
import { connect } from "./index.js";
import type { Command } from "./worker-client.js";

const port = parentPort!;
const db = await connect(workerData.app, workerData.options);
const subscriptions = new Map<number, () => void>();
port.on("message", async ({ seq, name, operation, args }: Command) => {
  try {
    if (operation === "subscribe") {
      subscriptions.set(
        seq,
        db[name].subscribe((snapshot) => port.postMessage({ seq, snapshot })),
      );
      port.postMessage({ seq });
    } else if (operation === "unsubscribe") {
      const key = Number(args[0]);
      subscriptions.get(key)?.();
      subscriptions.delete(key);
      port.postMessage({ seq });
    } else {
      const target = name === "$drift" ? db.$drift : db[name];
      if (!Object.hasOwn(target, operation)) throw Error("Unknown operation");
      const result = await Reflect.apply(
        Reflect.get(target, operation),
        target,
        args,
      );
      port.postMessage({ seq, result });
    }
  } catch (error) {
    port.postMessage({ seq, error });
  }
});
