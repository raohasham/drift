import { drift } from "../dist/index.js";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { performance } from "node:perf_hooks";
const root = mkdtempSync(tmpdir() + "/drift-subscriptions-");
const db = await drift.connect("benchmark", { file: root + "/db", url: "" });
const orders = db.orders;
let count = 0;
let id;
try {
  for (const size of [100, 1000, 5000, 10000]) {
    while (count < size) {
      const row = await orders.insert({
        status: count % 20 === 0 ? "open" : "paid",
        total: count,
      });
      id ??= row.id;
      count++;
    }
    const modes = ["none", "snapshot"];
    if (orders.onChange) modes.push("delta", "filtered");
    for (const mode of modes) {
      let calls = 0;
      const receive = () => calls++;
      const stop =
        mode === "snapshot"
          ? orders.subscribe(receive)
          : mode === "delta"
            ? orders.onChange(receive)
            : mode === "filtered"
              ? orders.where({ status: "open" }).subscribe(receive)
              : () => {};
      const samples = [];
      for (let n = 0; n < 25; n++) {
        const start = performance.now();
        await orders.replace(id, { status: "open", total: n });
        if (n >= 5) samples.push(performance.now() - start);
      }
      stop();
      if (mode !== "none") assert.equal(calls, mode === "delta" ? 25 : 26);
      samples.sort((a, b) => a - b);
      console.log(
        JSON.stringify({
          size,
          mode,
          medianMs: +((samples[9] + samples[10]) / 2).toFixed(3),
          p95Ms: +samples[18].toFixed(3),
        }),
      );
    }
  }
} finally {
  db.$drift.close();
  rmSync(root, { recursive: true, force: true });
}
