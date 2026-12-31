import { filter, pageOptions } from "./query.js";
import { z } from "zod";
import { options } from "./api.js";

const seq = z.int().positive();
const id = z.uuidv4();
const name = z
  .string()
  .regex(/^\w{1,64}$/)
  .refine((value) => value !== "then");
const data = z.record(z.string(), z.json());
export const row = data
  .refine((value) => id.safeParse(value["id"]).success)
  .transform((value) => ({ ...value, id: id.parse(value["id"]) }));
export const versioned = z.strictObject({ row, version: id });
export const initialization = z.strictObject({ app: z.string(), options });
export const command = z.discriminatedUnion("op", [
  z.strictObject({ op: z.literal("status") }),
  z.strictObject({ op: z.literal("pending") }),
  z.strictObject({ op: z.literal("conflicts") }),
  z.strictObject({ op: z.literal("dismiss"), id }),
  z.strictObject({ op: z.literal("close") }),
  z.strictObject({ op: z.literal("subscribe"), name, where: filter }),
  z.strictObject({ op: z.literal("onChange"), name, where: filter }),
  z.strictObject({
    op: z.literal("page"),
    name,
    where: filter,
    options: pageOptions,
  }),
  z.strictObject({
    op: z.literal("confirm"),
    id,
    timeoutMs: z.int().nonnegative().optional(),
  }),
  z.strictObject({ op: z.literal("rejected") }),
  z.strictObject({ op: z.literal("unsubscribe"), key: seq }),
  z.strictObject({ op: z.literal("insert"), name, data }),
  z.strictObject({ op: z.literal("create"), name, id, data }),
  z.strictObject({ op: z.literal("get"), name, id }),
  z.strictObject({ op: z.literal("read"), name, id }),
  z.strictObject({ op: z.literal("replace"), name, id, data }),
  z.strictObject({ op: z.literal("delete"), name, id }),
  z.strictObject({
    op: z.literal("compareAndSet"),
    name,
    id,
    version: id,
    data: data.nullable(),
  }),
  z.strictObject({ op: z.literal("all"), name, where: filter }),
]);
export type Command = z.infer<typeof command>;
export const envelope = z.strictObject({ seq, command });
export const saved = z.strictObject({ value: row, mutationId: id });
export const change = z.strictObject({
  id,
  type: z.enum(["insert", "update", "delete"]),
  row: row.nullable(),
});
export const page = z.strictObject({ rows: row.array(), next: id.nullable() });
export const reply = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("error"), seq, message: z.string() }),
  z.strictObject({ kind: z.literal("result"), seq, result: z.unknown() }),
  z.strictObject({ kind: z.literal("change"), seq, change }),
  z.strictObject({ kind: z.literal("snapshot"), seq, snapshot: z.array(row) }),
]);
