import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AsyncControls, Controls } from "./api.js";

export async function dashboard(client: { $drift: Controls | AsyncControls }) {
  const prefix = "/" + randomBytes(24).toString("hex") + "/";
  const assets = new Map<string, { body: Buffer; type: string }>();
  for (const [file, type] of [
    ["index.html", "text/html"],
    ["app.js", "text/javascript"],
    ["style.css", "text/css"],
  ] as const) {
    const body = await readFile(
      new URL("../dashboard/" + file, import.meta.url),
    );
    assets.set(prefix + (file === "index.html" ? "" : file), { body, type });
  }
  const server = createServer(async (req, res) => {
    const address = server.address();
    if (
      !address ||
      typeof address === "string" ||
      req.headers.host !== "127.0.0.1:" + address.port ||
      req.method !== "GET"
    ) {
      res.writeHead(403).end();
      return;
    }
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("Referrer-Policy", "no-referrer");
    res.setHeader(
      "Content-Security-Policy",
      "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'",
    );
    const asset = assets.get(req.url ?? "");
    if (asset) {
      res
        .writeHead(200, { "content-type": asset.type + "; charset=utf-8" })
        .end(asset.body);
      return;
    }
    if (req.url !== prefix + "status") {
      res.writeHead(404).end();
      return;
    }
    try {
      const [status, next] = await Promise.all([
        client.$drift.status(),
        client.$drift.pending(),
      ]);
      const queue = next.map(({ mutation, collection, id, data, base }) => ({
        mutation,
        collection,
        id,
        operation: !data ? "delete" : base ? "replace" : "create",
      }));
      res
        .writeHead(200, { "content-type": "application/json" })
        .end(JSON.stringify({ status, queue }));
    } catch {
      res.writeHead(503).end();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") {
    server.close();
    throw Error("Cannot start inspector");
  }
  return {
    url: "http://127.0.0.1:" + address.port + prefix,
    close() {
      server.close();
      server.closeAllConnections();
    },
  };
}
