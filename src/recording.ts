import { type Blackboard, Event, type EventDispatch, eventNameOf, Handoff } from "./core.js";
import { CSBQCVED } from "./cs.js";
import { ClockedEvent, SimClockCSBQCVED } from "./sim.js";

/** The blackboard key of the recordings field (spec recording.md#blackboard-keys). */
export const RECORDINGS_KEY = "recordings";
/** The outcome of a preempted event's record. */
export const PREEMPTED = "PREEMPTED";

/** A record (spec schemas/record.schema.json). */
export interface Record {
  event_id: number;
  event: string;
  args: unknown[];
  started_at: number | null;
  t: number;
  wake: boolean;
  outcome: unknown;
  duration?: number;
  actual_duration?: number;
  elapsed?: number | null;
  progress?: number;
  notes?: { [key: string]: unknown };
  partial_outcome?: unknown;
}

/** The recordings field: a buffer with exactly one consumer. */
export class RecordingLog {
  private records: Record[] = [];
  private arrived: (() => void)[] = [];

  append(r: Record): void {
    this.records.push(r);
    const a = this.arrived;
    this.arrived = [];
    for (const f of a) f();
  }

  /** Resolves once a record is buffered (or after `timeoutMs`), with everything buffered; removes them. */
  async take(timeoutMs?: number): Promise<Record[]> {
    if (this.records.length === 0) {
      await new Promise<void>((r) => {
        this.arrived.push(r);
        if (timeoutMs !== undefined) setTimeout(r, timeoutMs);
      });
    }
    const out = this.records;
    this.records = [];
    return out;
  }

  /** Records buffered now (not yet taken). */
  get pending(): number {
    return this.records.length;
  }

  /** A copy of everything buffered; does not consume. */
  snapshot(): Record[] {
    return [...this.records];
  }
}

/**
 * An event that opts in to recording (spec recording.md): subclasses
 * override `dispatch` (the quote, on the sim clock) and `runOutcome`, and
 * optionally `onPreempt`; never `finish`.
 */
export abstract class RecordingEvent extends ClockedEvent {
  /** Whether this record requests the consumer's attention. */
  wake = true;
  /** Set when the outcome consumed less than quoted (sim clock settling). */
  actualDuration: number | null = null;
  /** @internal */ outcome: unknown = undefined;
  private readonly preempt = new AbortController();

  /** The recording deserialize: zero tokens are allowed. */
  static override deserialize(ed: EventDispatch, blackboard: Blackboard, tokens: unknown[]): [unknown[], unknown[]] {
    return [[ed.reserveEventId(), blackboard], tokens];
  }

  /** Keeps the arguments and returns a duration quote; the default quotes nothing (wall clock only). */
  dispatch(_ed: EventDispatch, ..._args: any[]): unknown {
    return undefined;
  }

  /** The work: produces and applies the outcome, and returns it. */
  abstract runOutcome(ed: EventDispatch, ...args: any[]): unknown;

  /** Called when preempted; may set `wake`; may return notes. Must not change world state. */
  onPreempt(_ed: EventDispatch): { [key: string]: unknown } | undefined | void {
    return undefined;
  }

  /** Only reached on a dispatch that does not record: runs the outcome. */
  finish(ed: EventDispatch, ...args: any[]): unknown {
    return this.runOutcome(ed, ...args);
  }

  /** True once the dispatch has asked this event to stop. */
  preemptRequested(): boolean {
    return this.preempt.signal.aborted;
  }

  /** Aborted once the dispatch asks this event to stop. */
  get preemptSignal(): AbortSignal {
    return this.preempt.signal;
  }

  /** Resolves true once a preempt is requested, or false after `timeoutMs`. */
  waitPreempt(timeoutMs?: number): Promise<boolean> {
    const s = this.preempt.signal;
    if (s.aborted) return Promise.resolve(true);
    return new Promise((r) => {
      s.addEventListener("abort", () => r(true), { once: true });
      if (timeoutMs !== undefined) setTimeout(() => r(s.aborted), timeoutMs);
    });
  }

  /** @internal */
  requestPreempt(): void {
    this.preempt.abort();
  }
}

type CSBQCVEDClass = abstract new (...args: any[]) => CSBQCVED;

/**
 * The reference's `RecordingMixin`: writes a record when a recording
 * event completes, on any clock. The clock supplies `outcomeOf`,
 * `clockFields`, `wasPreempted` and `settle`.
 */
export function RecordingMixin<TBase extends CSBQCVEDClass>(Base: TBase) {
  abstract class Recording extends Base {
    override registerBlackboardAssets(blackboard: Blackboard, name: string): void {
      super.registerBlackboardAssets(blackboard, name);
      if (!(blackboard[RECORDINGS_KEY] instanceof RecordingLog)) blackboard[RECORDINGS_KEY] = new RecordingLog();
    }

    get recordings(): RecordingLog {
      return this.blackboard![RECORDINGS_KEY];
    }

    abstract clockNow(): number;

    record(event: RecordingEvent, args: unknown[], outcome: unknown, fields: Partial<Record> = {}): Record {
      const r: Record = {
        event_id: event.getId(),
        event: eventNameOf(event),
        args: [...args],
        started_at: event.startedAt,
        t: this.clockNow(),
        ...this.clockFields(event),
        wake: Boolean(event.wake),
        outcome,
      };
      if (event.actualDuration !== null) r.actual_duration = event.actualDuration;
      Object.assign(r, fields);
      this.recordings.append(r);
      return r;
    }

    recordPreempted(event: RecordingEvent, args: unknown[], fields: Partial<Record> = {}): Record {
      const f: Partial<Record> = {};
      const notes = event.onPreempt(this);
      if (notes && typeof notes === "object" && Object.keys(notes).length > 0) f.notes = notes;
      f.elapsed = event.startedAt === null ? null : this.clockNow() - event.startedAt;
      if (event.quotedDuration && f.elapsed !== null && f.elapsed !== undefined) {
        f.progress = f.elapsed / event.quotedDuration;
      }
      return this.record(event, args, PREEMPTED, { ...f, ...fields });
    }

    override async dispatchFinish(event: Event, ...args: unknown[]): Promise<void> {
      if (!(event instanceof RecordingEvent)) return super.dispatchFinish(event, ...args);
      const id = event.getId();
      try {
        if (event.dispatchFailed) {
          this.wasPreempted(event); // forget it as live
          return;
        }
        let outcome: unknown;
        try {
          outcome = await this.outcomeOf(event, ...args);
        } catch (e) {
          this.logException("run_outcome", event, e);
          this.wasPreempted(event);
          return;
        }
        if (this.wasPreempted(event)) {
          this.recordPreempted(event, args, { partial_outcome: outcome });
        } else {
          this.record(event, args, outcome);
          this.settle(event);
        }
      } finally {
        this.threadRegistry.delete(id);
        this.releaseEventId(id);
      }
    }

    // -- hooks (per clock) --
    abstract outcomeOf(event: RecordingEvent, ...args: unknown[]): unknown;
    clockFields(_event: RecordingEvent): Partial<Record> {
      return {};
    }
    wasPreempted(_event: RecordingEvent): boolean {
      return false;
    }
    settle(_event: RecordingEvent): void {}
  }
  return Recording;
}

/**
 * Recording on the sim clock: the reference's
 * `SimClockRecordingDispatch(blackboard, name)`. A recording event's
 * `runOutcome` runs at completion time; its record carries the quote.
 */
export class SimClockRecordingDispatch extends RecordingMixin(SimClockCSBQCVED) {
  clockNow(): number {
    return this.now;
  }

  outcomeOf(event: RecordingEvent, ...args: unknown[]): unknown {
    return event.runOutcome(this, ...args);
  }

  override clockFields(event: RecordingEvent): Partial<Record> {
    return { duration: event.quotedDuration ?? 0 };
  }

  /** Settles the clock back to started_at + actual_duration (spec recording.md#settling). */
  override settle(event: RecordingEvent): void {
    if (event.actualDuration === null || event.startedAt === null) return;
    const settled = event.startedAt + event.actualDuration;
    if (settled >= this.now) return; // at or beyond the quote: recorded, never settled
    if (this.engineAttached) {
      this.logger(
        "error",
        `${this.edId}: cannot settle the clock for ${eventNameOf(event)}@${event.getId()} back from ${this.now} ` +
          `to ${settled}: stepWorld() steps an engine, which has already stepped to the quote`,
      );
      return;
    }
    const next = this.timeToNext();
    if (next !== null && this.now + next < settled) return;
    this.now = settled;
  }

  /** A cancelled recording event's PREEMPTED record is written now. */
  override cancel(eventId: number): boolean {
    const e = this.takePending(eventId);
    if (!e) return false;
    if (e.event instanceof RecordingEvent) this.recordPreempted(e.event, e.args);
    return true;
  }
}

/**
 * Recording on the wall clock: the reference's
 * `WallClockRecordingDispatch(blackboard, name)`. A recording event's
 * `dispatch` runs inline (its quote is ignored), then `runOutcome` runs in
 * its own task; the record is written when it returns. `now` is monotonic
 * seconds.
 */
export class WallClockRecordingDispatch extends RecordingMixin(CSBQCVED) {
  private readonly live = new Map<number, RecordingEvent>();
  private readonly cancelled = new Set<number>();

  get now(): number {
    return performance.now() / 1000;
  }

  clockNow(): number {
    return this.now;
  }

  override dispatch(event: Event, ...args: unknown[]): void {
    if (!(event instanceof RecordingEvent)) return super.dispatch(event, ...args);
    if (!this.dispatchSwitch) throw new Error("dispatch switch is off");
    event.eventDispatch = this;
    event.dispatch(this, ...args); // keeps the arguments; the quote is ignored
    event.startedAt = this.now;
    const id = event.getId();
    this.live.set(id, event);
    const task = (async () => {
      await Handoff.at("dispatch");
      event.dispatchFailed = false;
      try {
        event.outcome = await event.runOutcome(this, ...args);
      } catch (e) {
        event.dispatchFailed = true;
        this.logException("run_outcome", event, e);
      }
      await Handoff.at("finish");
      await this.dispatchFinish(event, ...args);
    })();
    this.threadRegistry.set(id, task);
  }

  outcomeOf(event: RecordingEvent): unknown {
    return event.outcome;
  }

  override wasPreempted(event: RecordingEvent): boolean {
    const id = event.getId();
    this.live.delete(id);
    return this.cancelled.delete(id);
  }

  /** Asks a running recording event to stop; its PREEMPTED record is written when it returns. */
  cancel(eventId: number): boolean {
    const event = this.live.get(eventId);
    if (!event) return false;
    this.cancelled.add(eventId);
    event.requestPreempt();
    return true;
  }

  /** Recording events running now. */
  get runningRecordings(): number[] {
    return [...this.live.keys()];
  }
}
