import { z } from "zod";

const id = z.uuidv4();
const sequence = z.string().regex(/^(0|[1-9]\d{0,18})$/);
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
});

export function checkValue(value: unknown, depth = 0): void {
  if (depth > 32) throw RangeError("JSON exceeds 32 levels");
  if (typeof value === "string" && !value.isWellFormed())
    throw TypeError("Invalid Unicode");
  if (
    typeof value === "number" &&
    !(Math.abs(value) <= Number.MAX_SAFE_INTEGER)
  )
    throw RangeError("Number outside safe range");
  if (!value || typeof value !== "object") return;
  if (
    !Array.isArray(value) &&
    Object.getPrototypeOf(value) !== Object.prototype
  )
    throw TypeError("Expected plain JSON");
  for (const [key, descriptor] of Object.entries(
    Object.getOwnPropertyDescriptors(value),
  )) {
    if (key === "__proto__" || !key.isWellFormed() || !("value" in descriptor))
      throw TypeError("Invalid JSON property");
    if (descriptor.enumerable) checkValue(descriptor.value, depth + 1);
  }
}
