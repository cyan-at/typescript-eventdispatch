import type { Dispatcher } from "./dispatcher.js";
import { type Env, type Event, Handoff, type Item, Signal } from "./event.js";
import { CompositeSemaphore } from "./semaphore.js";

/** The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear). */
export const CLEARED_STATUS = -1;

/** Normalizes a lefts string: split on ",", deduplicated, sorted (spec cs.md#lefts). */
export function parseLefts(s: string): { lefts: string[]; identifier: string } {
  const lefts = [...new Set(s.split(","))].sort();
  return { lefts, identifier: lefts.join(",") };
}

/** @internal A dispatcher's CS registry. */
export class CsState {
  readonly registry = new Map<string, CompositeSemaphore>(); // left -> semaphore
  readonly ids = new Set<string>(); // identifiers of live CSWaits
  readonly pending = new Map<string, number>(); // dispatched CSWaits not yet waiting
  readonly changed = new Signal(); // a CSWait registered

  /** Counts one CSWait on identifier as waiting (or as never going to), and wakes the gate. */
  registered(identifier: string): void {
    const n = this.pending.get(identifier) ?? 0;
    if (n <= 1) this.pending.delete(identifier);
    else this.pending.set(identifier, n - 1);
    this.changed.notify();
  }

  /**
   * Takes this batch's CSWaits out, rejects overlapping ones, and
   * dispatches the rest (spec queue.md#cs-gate). Returns the accepted
   * identifiers and the remaining items.
   */
  dispatchWaits(d: Dispatcher, batch: Item[]): { expected: string[]; rest: Item[] } {
    const accepted: [Item, string][] = [];
    const rest: Item[] = [];
    const claimed = new Set<string>(); // lefts of CSWaits accepted in this batch
    const batchIds = new Set<string>(); // their identifiers
    for (const it of batch) {
      if (!Array.isArray(it) || it.length === 0 || it[0] !== "CSWait") {
        rest.push(it);
        continue;
      }
      const raw = it[1];
      if (typeof raw !== "string") {
        d.warn(`malformed CSWait ${JSON.stringify(it)}`);
        continue;
      }
      const { lefts, identifier } = parseLefts(raw);
      if (this.ids.has(identifier) || batchIds.has(identifier)) {
        // exactly the same lefts: joins
      } else if (lefts.some((l) => this.registry.has(l) || claimed.has(l))) {
        d.warn(`CSWait ${identifier} overlaps a live CSWait, rejected`);
        continue;
      } else {
        for (const l of lefts) claimed.add(l);
        batchIds.add(identifier);
      }
      accepted.push([it, identifier]);
    }
    for (const [it, identifier] of accepted) {
      this.pending.set(identifier, (this.pending.get(identifier) ?? 0) + 1);
      if (!d.dispatchItem(it)) this.registered(identifier); // never started: never waits
    }
    return { expected: accepted.map(([, id]) => id), rest };
  }

  /** Whether any of these identifiers has a CSWait not yet waiting. */
  outstanding(expected: Iterable<string>): boolean {
    for (const id of expected) if ((this.pending.get(id) ?? 0) > 0) return true;
    return false;
  }

  /** The gate: dispatch the CSWaits, then wait until every accepted one is waiting. */
  async gate(d: Dispatcher, batch: Item[]): Promise<Item[]> {
    await Handoff.at("gate");
    const { expected, rest } = this.dispatchWaits(d, batch);
    await Handoff.at("gate.wait");
    // judged by pending counts, never by registration, which cleanup empties
    while (this.outstanding(expected)) await this.changed.wait();
    await Handoff.at("gate.open");
    return rest;
  }

  /** Releases waiting CSWaits with CLEARED_STATUS: all, or those on left key's semaphore. */
  clear(key?: string): void {
    const done = new Set<CompositeSemaphore>();
    for (const [left, sem] of this.registry) {
      if ((key !== undefined && left !== key) || done.has(sem)) continue;
      done.add(sem);
      sem.releaseAll(CLEARED_STATUS);
    }
  }
}

function csOf(env: Env): CsState {
  const s = env.dispatcher.cs;
  if (!s) throw new Error("dispatcher has no CS (cs: true)");
  return s;
}

/**
 * Holds a pending item until every one of its lefts has been released
 * (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
 */
export class CSWait implements Event {
  private state: CsState | null = null;
  private lefts: string[] = [];
  private identifier = "";
  private sem: CompositeSemaphore | null = null;
  private status: unknown = null;
  private using = false;
  private cleaned = false;
  private signalled = false;

  async dispatch(env: Env, args: unknown[]): Promise<void> {
    const s = csOf(env);
    this.state = s;
    try {
      if (args.length < 2) throw new Error("CSWait: want lefts, requester, pending item");
      const raw = args[0];
      if (typeof raw !== "string") throw new Error(`CSWait: lefts ${String(raw)} is not a string`);
      const { lefts, identifier } = parseLefts(raw);
      this.lefts = lefts;
      this.identifier = identifier;
      const requester = String(args[1]);
      // join or create, in one step
      let sem = s.ids.has(identifier) ? s.registry.get(lefts[0]) : undefined;
      if (!sem) {
        sem = new CompositeSemaphore(lefts);
        s.ids.add(identifier);
        for (const l of lefts) s.registry.set(l, sem);
      }
      sem.users++; // created or joined: hold a share until cleanup
      this.using = true;
      this.sem = sem;
      try {
        this.status = await sem.acquire(requester, () => this.signal());
      } catch (e) {
        await this.cleanup();
        throw e;
      }
    } finally {
      this.signal(); // however dispatch ends, the gate must not wait for it
    }
  }

  private signal(): void {
    if (this.signalled) return;
    this.signalled = true;
    this.state?.registered(this.identifier);
  }

  /** Gives back this CSWait's share (once); the last user removes the registration. */
  private async cleanup(): Promise<void> {
    if (this.cleaned || !this.using) return;
    this.cleaned = true;
    await Handoff.at("cswait.cleanup");
    const s = this.state;
    const sem = this.sem;
    if (!s || !sem) return;
    sem.users--;
    if (sem.users > 0) return; // a later CSWait still uses it
    const owned = s.registry.get(this.lefts[0]) === sem;
    for (const l of this.lefts) if (s.registry.get(l) === sem) s.registry.delete(l);
    if (owned) s.ids.delete(this.identifier);
  }

  async finish(env: Env, args: unknown[]): Promise<void> {
    await this.cleanup();
    if (this.status === CLEARED_STATUS) return;
    env.enqueue(args.slice(2));
  }
}

/** Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`. */
export class CSRelease implements Event {
  async dispatch(env: Env, args: unknown[]): Promise<void> {
    const s = csOf(env);
    if (args.length !== 3) throw new Error(`CSRelease: want 3 arguments, got ${args.length}`);
    const raw = args[0];
    if (typeof raw !== "string") throw new Error(`CSRelease: lefts ${String(raw)} is not a string`);
    const status = args[2];
    if (typeof status !== "number" || !Number.isInteger(status)) {
      throw new Error(`CSRelease: status ${String(status)} is not an integer`);
    }
    await Handoff.at("semaphore.release");
    for (const l of parseLefts(raw).lefts) s.registry.get(l)?.releaseNow(l, status);
  }

  finish(): void {}
}
