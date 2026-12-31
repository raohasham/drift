import { z } from "zod";
import type { Row, Document, Change } from "./api.js";
import type { Write } from "./protocol.js";

export const filter = z
  .record(
    z.string().regex(/^[A-Za-z_][A-Za-z_0-9]{0,62}$/),
    z.union([z.string(), z.boolean(), z.number(), z.null()]),
  )
  .refine((fields) => Object.keys(fields).length <= 8);
export type Filter = z.infer<typeof filter>;
export const pageOptions = z.strictObject({
  limit: z.int().min(1).max(1000).optional(),
  after: z.uuidv4().optional(),
});
export type PageOptions = z.infer<typeof pageOptions>;
export type Delta = {
  name: string;
  id: string;
  before: Write | undefined;
  after: Write | undefined;
};
type Snapshot = Row<Document>[];
type Observer = (changes: Delta[]) => void;

function matches(write: Write | undefined, where: Filter) {
  if (!write?.data) return false;
  for (const [key, value] of Object.entries(where)) {
    if (write.data[key] !== value) return false;
  }
  return true;
}

function freeze<T extends object>(obj: T): T {
  for (const item of Object.values(obj))
    if (item && typeof item === "object") freeze(item);
  return Object.freeze(obj);
}

function project(changes: Delta[], where: Filter) {
  const result: Change<Document>[] = [];
  for (const { before, after, id } of changes) {
    const had = matches(before, where);
    const has = matches(after, where);
    if (!had && !has) continue;
    result.push(
      freeze({
        id,
        type: has ? (had ? "update" : "insert") : "delete",
        row: has ? { ...after?.data, id } : null,
      } satisfies Change<Document>),
    );
  }
  return result;
}

export class Subscriptions {
  private listeners = new Map<string, Set<Observer>>();
  private queue: Array<() => void> = [];
  private active = false;
  private add(name: string, listener: Observer) {
    const set = this.listeners.get(name) ?? new Set<Observer>();
    this.listeners.set(name, set);
    set.add(listener);
    return () => {
      set.delete(listener);
      if (!set.size && this.listeners.get(name) === set)
        this.listeners.delete(name);
    };
  }
  onChange(
    name: string,
    where: Filter,
    listener: (change: Change<Document>) => void,
  ) {
    const observer: Observer = (changes) => {
      for (const change of project(changes, where)) {
        if (!this.listeners.get(name)?.has(observer)) break;
        listener(change);
      }
    };
    return this.add(name, observer);
  }
  subscribe(
    name: string,
    where: Filter,
    rows: Snapshot,
    listener: (rows: Snapshot) => void,
  ) {
    const current = rows.map(freeze);
    const stop = this.add(name, (changes) => {
      const updates = project(changes, where);
      if (!updates.length) return;
      for (const { id, row } of updates) {
        let lo = 0,
          hi = current.length;
        while (lo < hi) {
          const middle = (lo + hi) >>> 1;
          const entry = current[middle];
          if (entry && entry.id < id) lo = middle + 1;
          else hi = middle;
        }
        const found = current[lo]?.id === id;
        if (row) current.splice(lo, found ? 1 : 0, row);
        else if (found) current.splice(lo, 1);
      }
      listener(current.slice());
    });
    try {
      listener(current.slice());
    } catch (error) {
      stop();
      throw error;
    }
    return stop;
  }
  notify = (changes: Delta[]) => {
    // Nested writes commit immediately. Capture recipients now so a later
    // subscription never replays changes already in its initial snapshot.
    const grouped = new Map<string, Delta[]>();
    for (const change of changes) {
      const group = grouped.get(change.name) ?? [];
      group.push(change);
      grouped.set(change.name, group);
    }
    for (const [name, deltas] of grouped) {
      const set = this.listeners.get(name);
      if (!set) continue;
      const recipients = [...set];
      this.queue.push(() => {
        for (const listener of recipients) {
          if (!set.has(listener)) continue;
          try {
            listener(deltas);
          } catch (error) {
            process.emitWarning(String(error));
          }
        }
      });
    }
    if (this.active || !this.queue.length) return;
    this.active = true;
    try {
      for (const deliver of this.queue) deliver();
    } finally {
      this.active = false;
      this.queue = [];
    }
  };
  close() {
    for (const set of this.listeners.values()) set.clear();
    this.listeners.clear();
  }
}
