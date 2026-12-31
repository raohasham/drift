import { z } from "zod";

const id = z.uuidv4();
export const sequence = z.string().regex(/^(0|[1-9]\d{0,18})$/);
export const mutation = z.strictObject({
  collection: z.string().regex(/^\w{1,64}$/),
  id,
  mutation: id,
  base: id.nullable(),
  data: z.record(z.string(), z.json()).nullable(),
});
export type Write = z.infer<typeof mutation>;
export const response = z.strictObject({
  events: z
    .array(
      z.strictObject({
        seq: sequence,
        mutation: id,
        accepted: z.boolean(),
        write: mutation.nullable(),
      }),
    )
    .max(64),
  more: z.boolean(),
  through: sequence.nullable(),
  snapshot: sequence.optional(),
  scope: z.string().optional(),
});

export function checkValue(input: unknown): void {
  let budget = 60000;
  function visit(value: unknown, depth: number): void {
    if (depth > 32) throw RangeError("JSON exceeds 32 levels");
    if (--budget < 0) throw RangeError("Document too large");
    if (value === null || typeof value === "boolean") return;
    if (typeof value === "string") {
      if (!value.isWellFormed()) throw TypeError("Invalid Unicode");
      budget -= Buffer.byteLength(value);
      if (budget < 0) throw RangeError("Document too large");
      return;
    }
    if (typeof value === "number") {
      if (!Number.isFinite(value) || Math.abs(value) > Number.MAX_SAFE_INTEGER)
        throw RangeError("Number outside safe range");
      return;
    }
    if (typeof value !== "object") throw TypeError("Expected JSON");
    const array = Array.isArray(value);
    if (!array && Object.getPrototypeOf(value) !== Object.prototype)
      throw TypeError("Expected plain JSON");
    const keys = Reflect.ownKeys(value);
    if (array && (keys.length !== value.length + 1 || value.length > budget))
      throw TypeError("Invalid or oversized array");
    for (const key of keys) {
      if (array && key === "length") continue;
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (
        typeof key !== "string" ||
        key === "__proto__" ||
        !key.isWellFormed() ||
        !descriptor?.enumerable ||
        !("value" in descriptor)
      )
        throw TypeError("Invalid JSON property");
      if (array && !/^(0|[1-9]\d*)$/.test(key))
        throw TypeError("Invalid array key");
      if (!array) budget -= Buffer.byteLength(key);
      visit(descriptor.value, depth + 1);
    }
  }
  visit(input, 0);
}
