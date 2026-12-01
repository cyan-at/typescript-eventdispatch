import { type Blackboard, Condition, Event, type EventDispatch, Handoff, type Item } from "./core.js";
import { BlackboardQueueCVED } from "./queue.js";
import { CompositeSemaphore } from "./semaphore.js";

/** The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear). */
export const CLEARED_STATUS = -1;

/** The blackboard key of the CS state (the reference's `volatile`). */
export const VOLATILE_KEY = "volatile";

/** Normalizes a lefts string: split on ",", deduplicated, sorted (spec cs.md#lefts). */
export function parseLefts(s: string): { lefts: string[]; identifier: string } {
  const lefts = [...new Set(s.split(","))].sort();
  return { lefts, identifier: lefts.join(",") };
}

/**
 * The CS registry, kept on the blackboard under `volatile` and shared by
 * every CS dispatch on that blackboard (the reference's cs_registry,
 * cs_set, cs_pending and cs_cv).
 */
export class CsState {
  readonly csRegistry = new Map<string, CompositeSemaphore>(); // left -> semaphore
  readonly csSet = new Set<string>(); // identifiers of live CSWaits
  readonly csPending = new Map<string, number>(); // dispatched CSWaits not yet waiting
  readonly csCv = new Condition(); // a CSWait registered
  /** @internal */
  readonly users = new Map<CompositeSemaphore, number>();

  /** Counts one CSWait on `identifier` as waiting (or as never going to), and wakes waiters. */
  registered(identifier: string): void {
    const n = this.csPending.get(identifier) ?? 0;
    if (n <= 1) this.csPending.delete(identifier);
    else this.csPending.set(identifier, n - 1);
    this.csCv.notifyAll();
  }

  /** Whether any of these identifiers has a CSWait not yet waiting. */
  outstanding(ids: Iterable<string>): boolean {
    for (const id of ids) if ((this.csPending.get(id) ?? 0) > 0) return true;
    return false;
  }
}

/** The CS state on a blackboard, created if absent. */
export function volatileOf(blackboard: Blackboard): CsState {
  if (!(blackboard[VOLATILE_KEY] instanceof CsState)) blackboard[VOLATILE_KEY] = new CsState();
  return blackboard[VOLATILE_KEY];
}

/**
 * The CS level (spec trunk.md#csbqcved): the reference's
 * `CSBQCVED(blackboard, name)`. Overrides `priorCb` with the CS gate.
 * Registers `CSWait` and `CSRelease` on the blackboard if they are absent.
 */
export class CSBQCVED extends BlackboardQueueCVED {
  override registerBlackboardAssets(blackboard: Blackboard, name: string): void {
    super.registerBlackboardAssets(blackboard, name);
    volatileOf(blackboard);
    if (!("CSWait" in blackboard)) blackboard["CSWait"] = CSWait;
    if (!("CSRelease" in blackboard)) blackboard["CSRelease"] = CSRelease;
  }

  /**
   * The CS partition (the reference's `_dispatch_cs_waits`): takes this
   * cycle's CSWaits out of the queue, rejects overlapping ones, and
   * dispatches the rest on the threaded vehicle (the queue level's
   * doDispatch, never an override). Returns the accepted identifiers.
   */
  async dispatchCsWaits(blackboard: Blackboard): Promise<string[]> {
    const s = volatileOf(blackboard);
    const accepted: [Item, string][] = [];
    const rest: Item[] = [];
    const claimed = new Set<string>(); // lefts of CSWaits accepted in this batch
    const batchIds = new Set<string>(); // their identifiers
    for (const it of blackboard[this.queueName] as Item[]) {
      if (!Array.isArray(it) || it.length === 0 || it[0] !== "CSWait") {
        rest.push(it);
        continue;
      }
      if (typeof it[1] !== "string") {
        this.internalLog(`malformed CSWait ${JSON.stringify(it)}`);
        continue;
      }
      const { lefts, identifier } = parseLefts(it[1]);
      if (s.csSet.has(identifier) || batchIds.has(identifier)) {
        // exactly the same lefts: joins
      } else if (lefts.some((l) => s.csRegistry.has(l) || claimed.has(l))) {
        this.internalLog(`left overlap caught, rejecting CSWait ${identifier}`);
        continue;
      } else {
        for (const l of lefts) claimed.add(l);
        batchIds.add(identifier);
      }
      accepted.push([it, identifier]);
    }
    // keep the queue's identity: producers hold a reference to it
    const queue: Item[] = blackboard[this.queueName];
    queue.splice(0, queue.length, ...rest);
    for (const [it, id] of accepted) {
      s.csPending.set(id, (s.csPending.get(id) ?? 0) + 1);
      if (!(await BlackboardQueueCVED.prototype.doDispatch.call(this, blackboard, it))) {
        s.registered(id); // never started: it will never register
      }
    }
    return accepted.map(([, id]) => id);
  }

  /**
   * The CS gate: this cycle's CSWaits dispatch first, and the rest of the
   * queue waits until every accepted one is waiting on its semaphore.
   */
  override async priorCb(blackboard: Blackboard): Promise<unknown> {
    await Handoff.at("gate");
    const ids = await this.dispatchCsWaits(blackboard);
    await Handoff.at("gate.wait");
    const s = volatileOf(blackboard);
    for (;;) {
      const seen = s.csCv.generation;
      if (!s.outstanding(ids)) break;
      await s.csCv.wait(seen);
    }
    await Handoff.at("gate.open");
    return undefined;
  }

  /** Releases waiting CSWaits with CLEARED_STATUS: all, or those on left `key`'s semaphore. */
  clearCsWaits(blackboard: Blackboard, key?: string): void {
    const s = volatileOf(blackboard);
    const done = new Set<CompositeSemaphore>();
    for (const [left, sem] of s.csRegistry) {
      if ((key !== undefined && left !== key) || done.has(sem)) continue;
      done.add(sem);
      sem.releaseAll(CLEARED_STATUS);
    }
  }

  /** The composite semaphore registered for `left`, if any. */
  semaphore(left: string): CompositeSemaphore | undefined {
    return volatileOf(this.blackboard!).csRegistry.get(left);
  }
}

function csOf(ed: EventDispatch): CsState {
  if (!ed.blackboard || !(ed.blackboard[VOLATILE_KEY] instanceof CsState)) {
    throw new Error("this dispatch has no CS (a CSBQCVED level)");
  }
  return ed.blackboard[VOLATILE_KEY];
}

/**
 * Holds a pending item until every one of its lefts has been released
 * (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
 */
export class CSWait extends Event {
  private state: CsState | null = null;
  private lefts: string[] = [];
  private identifier = "";
  private sem: CompositeSemaphore | null = null;
  private status: unknown = null;
  private cleaned = false;
  private signalled = false;

  override async dispatch(ed: EventDispatch, ...args: unknown[]): Promise<void> {
    const s = csOf(ed);
    this.state = s;
    try {
      if (args.length < 2) throw new Error("CSWait: want lefts, requester, pending item");
      const raw = args[0];
      if (typeof raw !== "string") throw new Error(`CSWait: lefts ${String(raw)} is not a string`);
      ({ lefts: this.lefts, identifier: this.identifier } = parseLefts(raw));
      const requester = String(args[1]);
      // join or create, in one step; take a share until cleanup
      let sem = s.csSet.has(this.identifier) ? s.csRegistry.get(this.lefts[0]) : undefined;
      if (!sem) {
        sem = new CompositeSemaphore(this.lefts);
        s.csSet.add(this.identifier);
        for (const l of this.lefts) s.csRegistry.set(l, sem);
      }
      s.users.set(sem, (s.users.get(sem) ?? 0) + 1);
      this.sem = sem;
      try {
        this.status = await sem.acquire(requester, () => this.signal(ed));
      } catch (e) {
        await this.cleanup();
        throw e;
      }
    } finally {
      this.signal(ed); // however dispatch ends, the gate must not wait for it
    }
  }

  private signal(ed: EventDispatch): void {
    if (this.signalled) return;
    this.signalled = true;
    this.state?.registered(this.identifier);
    if (ed instanceof BlackboardQueueCVED) ed.notify();
  }

  /** Gives back this CSWait's share (once); the last user removes the registration. */
  private async cleanup(): Promise<void> {
    const s = this.state;
    const sem = this.sem;
    if (this.cleaned || !s || !sem) return;
    this.cleaned = true;
    await Handoff.at("cswait.cleanup");
    const n = (s.users.get(sem) ?? 1) - 1;
    if (n > 0) {
      s.users.set(sem, n);
      return; // a later CSWait still uses it
    }
    s.users.delete(sem);
    const owned = s.csRegistry.get(this.lefts[0]) === sem;
    for (const l of this.lefts) if (s.csRegistry.get(l) === sem) s.csRegistry.delete(l);
    if (owned) s.csSet.delete(this.identifier);
  }

  override async finish(ed: EventDispatch, ...args: unknown[]): Promise<void> {
    await this.cleanup();
    if (this.status === CLEARED_STATUS) return;
    (ed as BlackboardQueueCVED).enqueue(args.slice(2));
  }
}

/** Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`. */
export class CSRelease extends Event {
  override async dispatch(ed: EventDispatch, ...args: unknown[]): Promise<void> {
    const s = csOf(ed);
    if (args.length !== 3) throw new Error(`CSRelease: want 3 arguments, got ${args.length}`);
    const raw = args[0];
    if (typeof raw !== "string") throw new Error(`CSRelease: lefts ${String(raw)} is not a string`);
    const status = args[2];
    if (typeof status !== "number" || !Number.isInteger(status)) {
      throw new Error(`CSRelease: status ${String(status)} is not an integer`);
    }
    await Handoff.at("semaphore.release");
    for (const l of parseLefts(raw).lefts) s.csRegistry.get(l)?.releaseNow(l, status);
  }

  override finish(): void {}
}
