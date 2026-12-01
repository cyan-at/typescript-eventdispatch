import { type Blackboard, Event, type EventClass, type EventDispatch, Handoff, type Item } from "./core.js";
import { CSBQCVED, volatileOf } from "./cs.js";
import { BlackboardQueueCVED } from "./queue.js";

/**
 * An event that reads its dispatch's clock (the reference's
 * `ClockedEvent`): the dispatch stamps `startedAt` and `quotedDuration`.
 */
export abstract class ClockedEvent extends Event {
  startedAt: number | null = null;
  quotedDuration: number | null = null;

  /** The dispatch's clock. */
  now(): number | null {
    const ed = this.eventDispatch as unknown as { now?: number } | null;
    return typeof ed?.now === "number" ? ed.now : null;
  }

  /** Clock time since the event started. */
  elapsed(): number | null {
    const now = this.now();
    return now === null || this.startedAt === null ? null : now - this.startedAt;
  }

  /** Elapsed over quoted duration, when there is a positive quote. */
  progress(): number | null {
    const e = this.elapsed();
    return e === null || !this.quotedDuration ? null : e / this.quotedDuration;
  }
}

/**
 * An event on the sim clock (the reference's `SimEvent`): `dispatch`
 * returns the duration and keeps the arguments; `finish` is the
 * completion step.
 */
export abstract class SimEvent extends ClockedEvent {}

interface Pending {
  at: number;
  seq: number;
  id: number;
}

function isCs(it: Item): boolean {
  return Array.isArray(it) && (it[0] === "CSWait" || it[0] === "CSRelease");
}

/** Completions fired between yields to the host, so a long run never freezes a page. */
const YIELD_EVERY = 256;

/**
 * The sim level (spec trunk.md#simclockcsbqcved): the reference's
 * `SimClockCSBQCVED(blackboard, name)`. Its clock, `now`, starts at 0 and
 * moves only when an event completes; `run` fires one completion per
 * cycle, soonest first, ties in quote order. A subclass that steps an
 * engine overrides `stepWorld`.
 */
export class SimClockCSBQCVED extends CSBQCVED {
  now = 0;
  /** @internal */ heap: Pending[] = [];
  /** @internal */ pendingMap = new Map<number, { event: Event; args: unknown[]; seq: number }>();
  /** @internal */ seq = 0;
  /** @internal */ csOutstanding = new Set<string>();
  /** @internal */ fired = 0;

  /** Quotes the event inline and schedules its completion; the CS pair dispatches threaded. */
  override async doDispatch(blackboard: Blackboard, item: Item): Promise<boolean> {
    if (!Array.isArray(item) || item.length === 0) return false;
    if (isCs(item)) return BlackboardQueueCVED.prototype.doDispatch.call(this, blackboard, item);
    try {
      const cls = blackboard[item[0] as string] as EventClass | undefined;
      if (typeof cls !== "function" || typeof cls.deserialize !== "function") {
        throw new Error(`no event class registered as ${JSON.stringify(item[0])}`);
      }
      const [ctorArgs, dispatchArgs] = cls.deserialize(this, blackboard, item.slice(1));
      const event = new cls(...ctorArgs);
      if (!this.dispatchSwitch) throw new Error("dispatch switch is off");
      event.eventDispatch = this;
      // dispatch's return is the duration: it quotes and keeps the arguments
      const duration = await event.dispatch(this, ...dispatchArgs);
      if (typeof duration !== "number" || !Number.isFinite(duration) || duration < 0) {
        throw new Error(`sim-time protocol: dispatch() must return a duration >= 0, got ${String(duration)}`);
      }
      if (event instanceof ClockedEvent) {
        event.startedAt = this.now;
        event.quotedDuration = duration;
      }
      const seq = this.seq++;
      this.push({ at: this.now + duration, seq, id: event.getId() });
      this.pendingMap.set(event.getId(), { event, args: dispatchArgs, seq });
      return true;
    } catch (e) {
      this.logger("warn", `${this.edId}: failed dispatch ${JSON.stringify(item)}`, e);
      return false;
    }
  }

  /** Steps the world from `fromT` to `toT`. Base: no world. Engine adapters override. */
  stepWorld(_fromT: number, _toT: number): unknown {
    return undefined;
  }

  /** Whether an engine is attached: true when a subclass overrides `stepWorld`. */
  get engineAttached(): boolean {
    return this.stepWorld !== SimClockCSBQCVED.prototype.stepWorld;
  }

  /** Fires the soonest live completion; its event id, or null. */
  async advanceOne(): Promise<number | null> {
    for (;;) {
      const top = this.pop();
      if (!top) return null;
      const entry = this.pendingMap.get(top.id);
      if (!entry || entry.seq !== top.seq) continue; // cancelled
      // taking it is one step: a cancel from now on is a no-op
      this.pendingMap.delete(top.id);
      await this.stepWorld(this.now, top.at);
      this.now = top.at;
      this.threadRegistry.set(top.id, Promise.resolve());
      await Handoff.at("finish");
      await this.dispatchFinish(entry.event, ...entry.args);
      if (++this.fired % YIELD_EVERY === 0) await new Promise((r) => setTimeout(r, 0));
      return top.id;
    }
  }

  /** @internal Removes a scheduled completion (cancel's first step). */
  takePending(eventId: number): { event: Event; args: unknown[] } | undefined {
    const e = this.pendingMap.get(eventId);
    if (e) this.pendingMap.delete(eventId);
    return e;
  }

  /** Removes a scheduled completion: the event never finishes. An unknown id does nothing. */
  cancel(eventId: number): boolean {
    return this.takePending(eventId) !== undefined;
  }

  hasPending(): boolean {
    return this.pendingMap.size > 0;
  }

  /** Completions scheduled and not yet fired or cancelled. */
  get scheduledEvents(): number {
    return this.pendingMap.size;
  }

  /** Clock time until the next live completion, or null. */
  timeToNext(): number | null {
    let best: number | null = null;
    for (const [id, e] of this.pendingMap) {
      const p = this.heap.find((h) => h.id === id && h.seq === e.seq);
      if (p && (best === null || p.at < best)) best = p.at;
    }
    return best === null ? null : best - this.now;
  }

  /**
   * The CS gate as a verdict: false while an accepted CSWait is not yet
   * waiting; never blocks. Once open, CSReleases dispatch threaded.
   */
  override async priorCb(blackboard: Blackboard): Promise<unknown> {
    await Handoff.at("gate");
    for (const id of await this.dispatchCsWaits(blackboard)) this.csOutstanding.add(id);
    const s = volatileOf(blackboard);
    for (const id of [...this.csOutstanding]) if (!s.outstanding([id])) this.csOutstanding.delete(id);
    if (this.csOutstanding.size > 0) return false;
    const queue: Item[] = blackboard[this.queueName];
    const releases = queue.filter((it) => Array.isArray(it) && it[0] === "CSRelease");
    if (releases.length > 0) {
      queue.splice(0, queue.length, ...queue.filter((it) => !(Array.isArray(it) && it[0] === "CSRelease")));
      for (const r of releases) await BlackboardQueueCVED.prototype.doDispatch.call(this, blackboard, r);
    }
    return true;
  }

  /** Idle only when nothing is queued and nothing is scheduled. */
  override idle(blackboard: Blackboard): boolean {
    return blackboard[this.queueName].length === 0 && this.pendingMap.size === 0;
  }

  /** Fires one completion per cycle; gated with nothing scheduled, waits for a registration. */
  override async afterDrain(blackboard: Blackboard, gateOpen: boolean): Promise<void> {
    if (this.pendingMap.size > 0) await this.advanceOne();
    else if (!gateOpen) await volatileOf(blackboard).csCv.waitFor(100);
  }

  // -- the heap ----------------------------------------------------------

  /** @internal */ less(a: Pending, b: Pending): boolean {
    return a.at < b.at || (a.at === b.at && a.seq < b.seq);
  }

  /** @internal */ push(e: Pending): void {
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

  /** @internal */ pop(): Pending | undefined {
    const h = this.heap;
    if (h.length === 0) return undefined;
    const top = h[0];
    const last = h.pop()!;
    if (h.length > 0) {
      h[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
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

/** @internal so `ed` typed as EventDispatch can reach the clock. */
export type Clocked = EventDispatch & { now: number };
