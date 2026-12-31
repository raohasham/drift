import { mkdirSync, readFileSync, writeFileSync, existsSync } from "node:fs";
import { createHash, randomBytes } from "node:crypto";
mkdirSync(".drift", { mode: 0o700, recursive: true });
const secret = () => randomBytes(32).toString("hex");
if (!existsSync(".drift/password"))
  writeFileSync(".drift/password", secret(), { mode: 0o600, flag: "wx" });
if (!existsSync(".drift/client.env"))
  writeFileSync(
    ".drift/client.env",
    `DRIFT_TOKEN=${secret()}\nDRIFT_URL=ws://127.0.0.1:8080\n`,
    { mode: 0o600, flag: "wx" },
  );
const token = readFileSync(".drift/client.env", "utf8").match(
  /^DRIFT_TOKEN=([a-f0-9]{64})$/m,
)?.[1];
if (!token) throw Error("Invalid development token");
const sha256 = createHash("sha256").update(token).digest("hex");
if (!existsSync(".drift/devices.json"))
  writeFileSync(
    ".drift/devices.json",
    JSON.stringify([
      { name: "development", sha256, read: ["*"], write: ["*"] },
    ]),
    { mode: 0o644, flag: "wx" },
  );
