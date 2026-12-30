import WebSocket from "ws";
import type { Store } from "./store.js";

export class Replication {
  private socket?: WebSocket;
  private timer?: NodeJS.Timeout;
  private busy = false;
  private dirty = false;
  private retries = 0;
  private closed = false;
  state = "offline";
  error?: string;
  constructor(
    private store: Store,
    private url: string,
    private token: string,
    private notify: (names: Set<string>) => void,
  ) {
    this.open();
  }
  private open() {
    this.state = "connecting";
    const socket = (this.socket = new WebSocket(this.url, {
      headers: { Authorization: "Bearer " + this.token },
      maxPayload: 2097152,
      handshakeTimeout: 10000,
      perMessageDeflate: false,
    }));
    socket.on("open", () => this.sync());
    socket.on("error", (error) => {
      this.error = error.message;
    });
    socket.on("close", () => {
      clearTimeout(this.timer);
      this.busy = false;
      this.state = "offline";
      if (!this.closed)
        this.timer = setTimeout(
          () => this.open(),
          Math.min(30000, 300 * 2 ** this.retries++) *
            (0.5 + Math.random() / 2),
        );
    });
    socket.on("message", (raw) => {
      if (this.closed) return;
      try {
        const page = JSON.parse(raw.toString());
        if (page === null) return this.sync();
        if (!this.busy) throw Error("Unexpected response");
        const changed = this.store.apply(page);
        this.busy = false;
        clearTimeout(this.timer);
        this.state = "online";
        this.error = undefined;
        this.retries = 0;
        if (this.dirty || page.length === 16 || this.store.status().pending)
          this.sync();
        else this.timer = setTimeout(() => this.sync(), 10000);
        this.notify(changed);
      } catch (error) {
        this.error = String(error);
        socket.terminate();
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
    this.timer = setTimeout(() => socket.terminate(), 15000);
    socket.send(JSON.stringify(this.store.request()));
  }
  close() {
    this.closed = true;
    clearTimeout(this.timer);
    this.socket?.terminate();
  }
}
