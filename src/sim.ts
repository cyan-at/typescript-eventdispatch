import { type DispatcherOptions, Dispatcher } from "./dispatcher.js";
import { type Env, type Event, Handoff, type Item } from "./event.js";

/** A scheduled completion. */
export interface Scheduled {
  readonly event: Event;
  readonly env: Env;
  readonly args: unknown[];
  readonly startedAt: number;
  readonly duration: number;
  readonly completeAt: number;
  /** @internal */ readonly seq: number;
}

export interface SimDispatcherOptions extends Omit<DispatcherOptions, "cs"> {
  /**
   * Steps an engine's world from one clock time to the next, before
   * each completion fires (spec sim.md#world-stepping). Passing it is
   * what makes an engine attached.
   */
  stepWorld?: (from: number, to: number) => void | Promise<void>;
}

/** Completions fired between yields to the host's task queue, so a long run never freezes a page. */
const YIELD_EVERY = 256;

function isCS(it: Item): boolean {
  return Array.isArray(it) && (it[0] === "CSWait" || it[0] === "CSRelease");
}

/**
 * A sim dispatch (spec sim.md): a CS queue dispatch whose events quote
 * durations. Its clock, `now`, starts at 0 and moves only when an
 * event completes. One driver fires completions in order of completion
 * time, ties in quote order, so a run is deterministic.
 *
 * An event's `dispatch` returns its quote synchronously (a number
 * >= 0) and does nothing else; its `finish` is the completion step.
 * CSWait and CSRelease stay outside the clock, in their own tasks.
 */
export class SimDispatcher extends Dispatcher {
  /** The simulated clock. */
  now = 0;
  /** Whether an engine is attached (a stepWorld was given). */
  readonly engineAttached: boolean;

  private readonly stepWorldFn: SimDispatcherOptions["stepWorld"];
  private readonly heap: { at: number; seq: number; id: number }[] = [];
  private readonly scheduledMap = new Map<number, Scheduled>();
  private seq = 0;
  private readonly outstanding = new Set<string>(); // accepted CSWaits not yet waiting
  private fired = 0;

  constructor(name: string, options: SimDispatcherOptions = {}) {
    super(name, { ...options, cs: true });
    this.stepWorldFn = options.stepWorld;
    this.engineAttached = options.stepWorld !== undefined;
  }

  /** Completions scheduled and not yet fired or cancelled. */
  get scheduledEvents(): number {
    return this.scheduledMap.size;
  }

  /** Clock time until the next scheduled completion, or null. */
  timeToNext(): number | null {
    const at = this.nextAt();
    return at === null ? null : at - this.now;
  }

  /** @internal The earliest live completion time, or null. */
  nextAt(): number | null {
    let best: number | null = null;
    for (const s of this.scheduledMap.values()) if (best === null || s.completeAt < best) best = s.completeAt;
    return best;
  }

  /**
   * Removes a scheduled completion: the event never finishes (spec
   * sim.md#cancel). An id that is not scheduled does nothing. Returns
   * whether it cancelled.
   */
  cancel(eventId: number): boolean {
    const s = this.scheduledMap.get(eventId);
    if (!s) return false;
    this.scheduledMap.delete(eventId);
    this.cancelled(s);
    return true;
  }

  /** Called when a scheduled event is cancelled. */
  protected cancelled(_s: Scheduled): void {}

  // -- the driver ------------------------------------------------------

  protected override async run(): Promise<void> {
    while (this.running) {
      if (this.queue.length === 0 && this.scheduledMap.size === 0) {
        await this.idle();
        continue;
      }
      const open = await this.drainCycle();
      if (this.scheduledMap.size > 0) await this.advanceOne();
      else if (!open) await Promise.race([this.cs!.changed.wait(), this.idle()]); // a registration, enqueue or stop
    }
  }

  /**
   * One drain: the CS gate as a verdict (spec sim.md#cs). While an
   * accepted CSWait is not yet waiting, the rest of the queue stays
   * queued and the driver keeps firing completions.
   */
  private async drainCycle(): Promise<boolean> {
    await Handoff.at("gate");
    const cs = this.cs!;
    const { expected, rest } = cs.dispatchWaits(this, this.queue);
    this.queue = rest;
    for (const id of expected) this.outstanding.add(id);
    for (const id of [...this.outstanding]) if (!cs.outstanding([id])) this.outstanding.delete(id);
    if (this.outstanding.size > 0) return false;
    const batch = this.queue;
    this.queue = [];
    // releases complete by condition, not duration: never quoted
    for (const it of batch) if (isCS(it)) super.dispatchItem(it);
    for (const it of batch) if (!isCS(it)) this.dispatchItem(it);
    return true;
  }

  /** Quotes an item and schedules its completion; false (logged) if it fails. @internal */
  override dispatchItem(it: Item): boolean {
    if (isCS(it)) return super.dispatchItem(it);
    try {
      const { event, env, args } = this.prepare(it);
      const quote = event.dispatch(env, args);
      if (typeof quote !== "number" || !Number.isFinite(quote) || quote < 0) {
        const got = quote instanceof Promise ? "a promise" : String(quote);
        throw new Error(`sim dispatch must return a duration >= 0 synchronously, got ${got}`);
      }
      const s: Scheduled = {
        event, env, args, startedAt: this.now, duration: quote, completeAt: this.now + quote, seq: this.seq++,
      };
      this.scheduledMap.set(env.id, s);
      this.push({ at: s.completeAt, seq: s.seq, id: env.id });
      return true;
    } catch (e) {
      this.logger("warn", `${this.name}: item failed: ${JSON.stringify(it)}`, e);
      return false;
    }
  }

  /** Fires the soonest scheduled completion; returns its event id, or null. */
  private async advanceOne(): Promise<number | null> {
    for (;;) {
      const top = this.pop();
      if (!top) return null;
      const s = this.scheduledMap.get(top.id);
      if (!s || s.seq !== top.seq) continue; // cancelled
      // taking it is one step: a cancel from now on is a no-op
      this.scheduledMap.delete(top.id);
      if (this.stepWorldFn) await this.stepWorldFn(this.now, s.completeAt);
      this.now = s.completeAt;
      this.live++;
      try {
        await Handoff.at("finish");
        await this.complete(s);
      } finally {
        this.live--;
      }
      if (++this.fired % YIELD_EVERY === 0) await new Promise((r) => setTimeout(r, 0));
      return top.id;
    }
  }

  /** The completion step: finish. */
  protected async complete(s: Scheduled): Promise<void> {
    await this.guard("finish", s.env, () => s.event.finish(s.env, s.args));
  }

  // -- the heap ----------------------------------------------------------

  private less(a: { at: number; seq: number }, b: { at: number; seq: number }): boolean {
    return a.at < b.at || (a.at === b.at && a.seq < b.seq);
  }

  private push(e: { at: number; seq: number; id: number }): void {
    const h = this.heap;
    h.push(e);
    let i = h.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (!this.less(h[i], h[p])) break;
      [h[i], h[p]] = [h[p], h[i]];
      i = p;
    }
  }

  private pop(): { at: number; seq: number; id: number } | undefined {
    const h = this.heap;
    if (h.length === 0) return undefined;
    const top = h[0];
    const last = h.pop()!;
    if (h.length > 0) {
      h[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1, r = l + 1;
        let m = i;
        if (l < h.length && this.less(h[l], h[m])) m = l;
        if (r < h.length && this.less(h[r], h[m])) m = r;
        if (m === i) break;
        [h[i], h[m]] = [h[m], h[i]];
        i = m;
      }
    }
    return top;
  }
}
