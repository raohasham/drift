import { z } from "zod";
import { mutation, sequence } from "./protocol.js";

export const reason = z.enum([
  "write_forbidden",
  "dependency_rejected",
  "conflict",
]);
export const rejection = z.object({ write: mutation, reason });
export const receipt = z.discriminatedUnion("status", [
  z.object({
    status: z.literal("accepted"),
    mutationId: z.uuidv4(),
    seq: sequence,
  }),
  z.object({
    status: z.literal("rejected"),
    mutationId: z.uuidv4(),
    reason,
    seq: sequence.nullable(),
  }),
  z.object({ status: z.literal("timeout"), mutationId: z.uuidv4() }),
]);
export type Receipt = z.infer<typeof receipt>;
export type Confirmation = Exclude<Receipt, { status: "timeout" }>;
export type Handle = {
  mutationId: string;
  confirmed(timeoutMs?: number): Promise<Receipt>;
};
export function withHandle<T extends object>(
  result: T,
  mutationId: string,
  confirm: (id: string, timeoutMs?: number) => Promise<Receipt>,
): T & Handle {
  const handle = Object.assign(result, {
    mutationId,
    confirmed: (timeoutMs?: number) => confirm(mutationId, timeoutMs),
  });
  Object.defineProperties(handle, {
    mutationId: { enumerable: false, writable: false },
    confirmed: { enumerable: false, writable: false },
  });
  return handle;
}

type Listener = { finish: (r: Receipt) => void; cancel: () => void };
export class Confirmations {
  private listeners = new Map<string, Set<Listener>>();
  constructor(private lookup: (id: string) => Confirmation | undefined) {}
  async wait(id: string, timeoutMs = 15000): Promise<Receipt> {
    z.uuidv4().parse(id);
    z.int().min(0).max(2147483647).parse(timeoutMs);
    const result = this.lookup(id);
    if (result) return result;
    return new Promise<Receipt>((resolve, reject) => {
      const group = this.listeners.get(id) ?? new Set<Listener>();
      const cleanup = () => {
        clearTimeout(timer);
        group.delete(listener);
        if (!group.size) this.listeners.delete(id);
      };
      const listener: Listener = {
        finish: (r) => {
          cleanup();
          resolve(r);
        },
        cancel: () => {
          cleanup();
          reject(Error("Database closed while awaiting confirmation"));
        },
      };
      const timer = setTimeout(
        () => listener.finish({ status: "timeout", mutationId: id }),
        timeoutMs,
      );
      group.add(listener);
      this.listeners.set(id, group);
    });
  }
  publish(results: Confirmation[]) {
    for (const result of results) {
      const group = this.listeners.get(result.mutationId);
      if (group) for (const listener of group) listener.finish(result);
    }
  }
  close() {
    for (const group of this.listeners.values())
      for (const listener of group) listener.cancel();
  }
}
