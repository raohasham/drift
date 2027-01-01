import type { Handle, Receipt, rejection } from "./results.js";
import type { PageOptions } from "./query.js";
import { z } from "zod";
import { mutation, sequence } from "./protocol.js";

export const options = z.strictObject({
  file: z.string().optional(),
  maxLocalBytes: z.int().positive().optional(),
  identity: z
    .string()
    .min(1)
    .max(256)
    .refine((value) => value.isWellFormed() && !value.includes("\0"))
    .optional(),
  url: z.string().optional(),
  token: z.string().optional(),
  collections: z
    .array(z.string().regex(/^\w{1,64}$/))
    .min(1)
    .max(128)
    .optional(),
});
export type Options = z.infer<typeof options>;
export type Document = Record<string, z.JSONType>;
export type Schema = Record<string, object>;
export type Row<T> = T & { id: string };
export type Versioned<T> = { row: Row<T>; version: string };
export type Change<T> = {
  id: string;
  type: "insert" | "update" | "delete";
  row: Row<T> | null;
};
export type Page<T> = { rows: Row<T>[]; next: string | null };
export type Criteria<T> = Partial<{
  [K in keyof T]: Extract<T[K], string | number | boolean | null>;
}>;
export interface Query<T> {
  all(): Promise<Row<T>[]>;
  page(options?: PageOptions): Promise<Page<T>>;
  subscribe(listener: (rows: Row<T>[]) => void): () => void;
  onChange(listener: (change: Change<T>) => void): () => void;
}
export interface Collection<T> extends Query<T> {
  where(fields: Criteria<T>): Query<T>;
  insert(data: T): Promise<Row<T> & Handle>;
  create(id: string, data: T): Promise<Row<T> & Handle>;
  replace(id: string, data: T): Promise<Handle>;
  delete(id: string): Promise<Handle>;
  get(id: string): Promise<Row<T> | undefined>;
  read(id: string): Promise<Versioned<T> | undefined>;
  compareAndSet(id: string, version: string, data: T | null): Promise<Handle>;
}

export const status = z.strictObject({
  cursor: sequence,
  pending: z.int().nonnegative(),
  rejected: z.int().nonnegative(),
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
  rejected(): z.infer<typeof rejection>[];
  confirm(id: string, timeoutMs?: number): Promise<Receipt>;
  dismiss(id: string): void;
  close(): void;
};
export type AsyncControls = {
  [K in keyof Controls]: (
    ...args: Parameters<Controls[K]>
  ) => Promise<Awaited<ReturnType<Controls[K]>>>;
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
