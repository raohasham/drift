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
  z.strictObject({ op: z.literal("subscribe"), name }),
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
  z.strictObject({ op: z.literal("all"), name }),
]);
export type Command = z.infer<typeof command>;
export const envelope = z.strictObject({ seq, command });
export const reply = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("error"), seq, message: z.string() }),
  z.strictObject({ kind: z.literal("result"), seq, result: z.unknown() }),
  z.strictObject({ kind: z.literal("snapshot"), seq, snapshot: z.array(row) }),
]);
