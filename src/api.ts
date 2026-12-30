import { z } from "zod";
import { mutation, sequence } from "./protocol.js";

export const options = z.strictObject({
  file: z.string().optional(),
  url: z.string().optional(),
  token: z.string().optional(),
});
export type Options = z.infer<typeof options>;
export type Document = Record<string, z.JSONType>;
export type Schema = Record<string, object>;
export type Row<T> = T & { id: string };
export type Versioned<T> = { row: Row<T>; version: string };
export interface Collection<T> {
  insert(data: T): Promise<Row<T>>;
  create(id: string, data: T): Promise<Row<T>>;
  replace(id: string, data: T): Promise<void>;
  delete(id: string): Promise<void>;
  get(id: string): Promise<Row<T> | undefined>;
  read(id: string): Promise<Versioned<T> | undefined>;
  compareAndSet(id: string, version: string, data: T | null): Promise<void>;
  all(): Promise<Row<T>[]>;
  subscribe(listener: (rows: Row<T>[]) => void): () => void;
}

export const status = z.strictObject({
  cursor: sequence,
  pending: z.int().nonnegative(),
  conflicts: z.int().nonnegative(),
  state: z.enum(["online", "local", "connecting", "offline", "blocked"]),
  error: z.string().optional(),
});
export const edits = z.array(mutation);
export type Status = z.infer<typeof status>;
export type Controls = {
  status(): Status;
  pending(): z.infer<typeof edits>;
  conflicts(): z.infer<typeof edits>;
  dismiss(id: string): void;
  close(): void;
};
export type AsyncControls = {
  [K in keyof Controls]: (
    ...args: Parameters<Controls[K]>
  ) => Promise<ReturnType<Controls[K]>>;
};

export function expose<S extends Schema, C extends Controls | AsyncControls>(
  control: C,
  collection: (name: string) => Collection<Document>,
) {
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
        return undefined;
      },
    },
  ) as { $drift: C } & { [K in keyof S]: Collection<S[K]> };
}
