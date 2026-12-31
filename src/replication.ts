import type { Delta } from "./query.js";
import { z } from "zod";
import type { Status } from "./api.js";
import WebSocket from "ws";
import type { Store } from "./store.js";

export class Replication {
  private socket?: WebSocket;
  private timer?: NodeJS.Timeout;
  private busy = false;
  private single = false;
  private sent: string[] = [];
  private awaiting: string[] = [];
  private denied: string[] = [];
  private snapshot: string | undefined;
  private initialized = false;
  private dirty = false;
  private retries = 0;
  private closed = false;
  private through: string | undefined;
  state: Status["state"] = "offline";
  error: string | undefined;
  constructor(
    private store: Store,
    private url: string,
    private token: string,
    private notify: (changes: Delta[]) => void,
    private collections?: string[],
  ) {
    this.open();
  }
  private open() {
    this.state = "connecting";
    const socket = (this.socket = new WebSocket(this.url, {
      headers: { Authorization: "Bearer " + this.token },
      maxPayload: 5 * 1024 * 1024,
      handshakeTimeout: 10000,
      perMessageDeflate: false,
    }));
    socket.on("open", () => this.sync());
    socket.on("unexpected-response", (_, response) => {
      const status = response.statusCode ?? 0;
      response.destroy();
      if ([400, 401, 403, 404, 426].includes(status)) {
        this.block("HTTP " + status);
      } else {
        this.error = "HTTP " + status;
        socket.terminate();
      }
    });
    socket.on("error", (error) => {
      if (!this.closed) this.error = error.message;
    });
    socket.on("close", () => {
      clearTimeout(this.timer);
      this.busy = false;
      if (this.closed) return;
      this.through = undefined;
      this.awaiting = [];
      this.state = "offline";
      this.timer = setTimeout(
        () => this.open(),
        Math.min(30000, 300 * 2 ** this.retries++) * (0.5 + Math.random() / 2),
      );
    });
    socket.on("message", (raw) => {
      if (this.closed) return;
      try {
        const page = JSON.parse(raw.toString());
        if (page === null) return this.sync();
        if (!this.busy) throw Error("Unexpected response");
        if (page?.error === "write_forbidden" && this.sent.length) {
          const denied = z
            .array(z.uuidv4())
            .min(1)
            .optional()
            .parse(page.denied);
          const ids = denied ?? (this.sent.length === 1 ? this.sent : []);
          if (ids.some((id) => !this.sent.includes(id)))
            throw Error("Invalid rejected mutation");
          this.denied = ids;
          this.single = !denied;
          this.busy = false;
          clearTimeout(this.timer);
          this.retries = 0;

          this.sync();
          return;
        }
        if (typeof page?.error === "string") return this.block(page.error);
        const { changed, more, through, snapshot, missing } = this.store.apply(
          page,
          this.through,
          this.sent.length ? this.sent : this.awaiting,
        );
        this.awaiting = missing;
        if (!more && this.denied.length) {
          changed.push(...this.store.reject(this.denied));
          this.denied = [];
        }
        const finishing = this.snapshot !== undefined || snapshot !== undefined;
        this.snapshot = more ? snapshot : undefined;
        this.initialized = true;
        if (through) this.through = through;
        if (
          this.through &&
          BigInt(this.store.status().cursor) >= BigInt(this.through)
        )
          this.through = undefined;
        this.busy = false;
        clearTimeout(this.timer);
        this.state = "online";
        this.error = undefined;
        this.retries = 0;
        if (this.dirty || more || finishing || this.store.status().pending)
          this.sync();
        else this.timer = setTimeout(() => this.sync(), 10000);
        this.notify(changed);
      } catch (error) {
        this.block(
          error instanceof Error
            ? error.name + ": invalid or unwritable feed"
            : "Invalid replication response",
        );
      }
    });
  }
  sync() {
    const socket = this.socket;
    if (this.closed || socket?.readyState !== WebSocket.OPEN) return;
    if (this.busy) {
      this.dirty = true;
      return;
    }
    clearTimeout(this.timer);
    this.busy = true;
    this.dirty = false;
    this.timer = setTimeout(() => {
      this.error = "Replication response timed out";
      this.state = "offline";
      socket.terminate();
    }, 15000);
    try {
      const req = this.store.request(this.through, this.single);
      if (this.snapshot !== undefined || this.denied.length) req.writes = [];
      this.sent = req.writes.map((w) => w.mutation);
      const snapshot =
        this.snapshot ??
        (!this.denied.length &&
        !this.initialized &&
        req.cursor === "0" &&
        !this.sent.length
          ? "0"
          : undefined);
      socket.send(
        JSON.stringify({
          ...req,
          scope: this.store.scope(),
          collections: this.collections,
          snapshot,
        }),
      );
    } catch {
      this.block("Failed to read mutation queue");
    }
  }
  private block(reason: string) {
    this.state = "blocked";
    this.error = reason;
    this.closed = true;
    clearTimeout(this.timer);
    this.socket?.terminate();
  }
  close() {
    this.closed = true;
    clearTimeout(this.timer);
    if (this.socket?.readyState === WebSocket.OPEN) this.socket.close(1000);
    else this.socket?.terminate();
  }
}
