import { type DispatcherOptions, Dispatcher } from "./dispatcher.js";
import { Deferred, Deserializers, type Env, type Event, Handoff } from "./event.js";
import { type Scheduled, SimDispatcher, type SimDispatcherOptions } from "./sim.js";

/** The blackboard key of the recordings field (spec recording.md#blackboard-keys). */
export const RECORDINGS_KEY = "recordings";
/** The outcome of a preempted event's record. */
export const PREEMPTED = "PREEMPTED";

/** A record (spec schemas/record.schema.json). */
export interface Record {
  event_id: number;
  event: string;
  args: unknown[];
  started_at: number;
  t: number;
  wake: boolean;
  outcome: unknown;
  duration?: number;
  actual_duration?: number;
  elapsed?: number;
  progress?: number;
  notes?: { [key: string]: unknown };
  partial_outcome?: unknown;
}

/**
 * The recordings field: a buffer with exactly one consumer (spec
 * recording.md#the-recordings-field).
 */
export class RecordingLog {
  private records: Record[] = [];
  private arrived = new Deferred<void>();

  /** @internal */
  append(r: Record): void {
    this.records.push(r);
    const a = this.arrived;
    this.arrived = new Deferred<void>();
    a.resolve();
  }

  /** Resolves once at least one record is buffered, with everything buffered, in order; removes them. */
  async take(): Promise<Record[]> {
    while (this.records.length === 0) await this.arrived.promise;
    const out = this.records;
    this.records = [];
    return out;
  }

  /** Records buffered now (not yet taken). */
  get pending(): number {
    return this.records.length;
  }

  /** A copy of everything buffered; does not consume. For tests and diagnostics. */
  snapshot(): Record[] {
    return [...this.records];
  }
}

/**
 * An event that opts in to recording (spec recording.md#recording-protocol).
 * Subclasses implement `runOutcome`, and `dispatch` (the quote) to run
 * on the sim clock; never `finish`. Register them with
 * `RecordingEvent.deserialize`, which accepts zero arguments.
 */
export abstract class RecordingEvent implements Event {
  /** The recording deserialize: any arguments, including none. */
  static readonly deserialize = Deserializers.anyArguments;

  /** Whether this record requests the consumer's attention; the event's own decision. */
  wake = true;
  /** Set by runOutcome when the outcome took less than the quote. */
  actualDuration: number | undefined = undefined;

  private readonly preempt = new AbortController();

  /** Scheduling only: keep the arguments, return a quote. Required on the sim clock; ignored on the wall clock. */
  dispatch(_env: Env, _args: unknown[]): number | undefined {
    return undefined;
  }

  /** The work: produce and apply the outcome, and return it. */
  abstract runOutcome(env: Env, args: unknown[]): unknown;

  /** Called when the event is preempted; may set wake and return notes. Must not change world state. */
  onPreempt(_env: Env): { [key: string]: unknown } | undefined | void {
    return undefined;
  }

  /** On a dispatch that does not record: runs the outcome, records nothing. */
  async finish(env: Env, args: unknown[]): Promise<void> {
    await this.runOutcome(env, args);
  }

  // -- wall-clock cooperation ----------------------------------------

  /** Aborted once the dispatch asks this event to stop. */
  get preemptSignal(): AbortSignal {
    return this.preempt.signal;
  }

  preemptRequested(): boolean {
    return this.preempt.signal.aborted;
  }

  /** Resolves once a preempt is requested. */
  waitPreempt(): Promise<void> {
    const s = this.preempt.signal;
    if (s.aborted) return Promise.resolve();
    return new Promise((r) => s.addEventListener("abort", () => r(), { once: true }));
  }

  /** @internal */
  requestPreempt(): void {
    this.preempt.abort();
  }
}

/** Builds a record. */
function record(
  env: Env, ev: RecordingEvent, args: unknown[], startedAt: number, t: number,
  outcome: unknown, fields: Partial<Record>,
): Record {
  const r: Record = {
    event_id: env.id, event: env.name, args: [...args], started_at: startedAt, t, wake: Boolean(ev.wake), outcome,
  };
  if (ev.actualDuration !== undefined) r.actual_duration = ev.actualDuration;
  return Object.assign(r, fields);
}

/** on_preempt's notes, then the elapsed (and progress) fields. */
function preemptFields(env: Env, ev: RecordingEvent, elapsed: number, duration?: number): Partial<Record> {
  const f: Partial<Record> = {};
  const notes = ev.onPreempt(env);
  if (notes && typeof notes === "object" && Object.keys(notes).length > 0) f.notes = notes;
  f.elapsed = elapsed;
  if (duration !== undefined && duration > 0) f.progress = elapsed / duration;
  return f;
}

function registerLog(d: Dispatcher): RecordingLog {
  let log = d.blackboard.get<RecordingLog>(RECORDINGS_KEY);
  if (!(log instanceof RecordingLog)) {
    log = new RecordingLog();
    d.blackboard.set(RECORDINGS_KEY, log);
  }
  return log;
}

/**
 * Recording on the sim clock (spec recording.md). A recording event's
 * runOutcome runs at completion time; its record carries the quote.
 */
export class SimRecordingDispatcher extends SimDispatcher {
  readonly recordings: RecordingLog;

  constructor(name: string, options: SimDispatcherOptions = {}) {
    super(name, options);
    this.recordings = registerLog(this);
  }

  protected override async complete(s: Scheduled): Promise<void> {
    const ev = s.event;
    if (!(ev instanceof RecordingEvent)) return super.complete(s);
    let outcome: unknown;
    try {
      outcome = await ev.runOutcome(s.env, s.args);
    } catch (e) {
      this.logger("error", `${this.name}: ${s.env.name}@${s.env.id} run_outcome failed`, e);
      return; // no record; the event is released
    }
    this.recordings.append(record(s.env, ev, s.args, s.startedAt, this.now, outcome, { duration: s.duration }));
    this.settle(s, ev);
  }

  /** Settles the clock back to started_at + actual_duration (spec recording.md#settling). */
  private settle(s: Scheduled, ev: RecordingEvent): void {
    if (ev.actualDuration === undefined) return;
    const settled = s.startedAt + ev.actualDuration;
    if (settled >= this.now) return; // at or beyond the quote: recorded, never settled
    if (this.engineAttached) {
      this.logger("error", `${this.name}: cannot settle the clock for ${s.env.name}@${s.env.id} back from `
        + `${this.now} to ${settled}: an engine is attached, and has already stepped to the quote`,
        new Error("settle with an engine attached"));
      return;
    }
    const next = this.nextAt();
    if (next !== null && next < settled) return;
    this.now = settled;
  }

  /** A cancelled recording event's PREEMPTED record is written now. */
  protected override cancelled(s: Scheduled): void {
    const ev = s.event;
    if (!(ev instanceof RecordingEvent)) return;
    const elapsed = this.now - s.startedAt;
    this.recordings.append(record(s.env, ev, s.args, s.startedAt, this.now, PREEMPTED,
      { duration: s.duration, ...preemptFields(s.env, ev, elapsed, s.duration) }));
  }
}

/** A monotonic clock in seconds (web standard `performance.now`). */
function monotonicSeconds(): number {
  return performance.now() / 1000;
}

/**
 * Recording on the wall clock (spec recording.md#wall-clock): a CS
 * queue dispatch whose `now` is monotonic seconds. A recording event's
 * dispatch runs inline (its quote is ignored), then runOutcome runs in
 * its own task; the record is written when it returns.
 */
export class WallRecordingDispatcher extends Dispatcher {
  readonly recordings: RecordingLog;
  private readonly active = new Map<number, { ev: RecordingEvent; cancelled: boolean }>();

  constructor(name: string, options: Omit<DispatcherOptions, "cs"> = {}) {
    super(name, { ...options, cs: true });
    this.recordings = registerLog(this);
  }

  get now(): number {
    return monotonicSeconds();
  }

  /**
   * Asks a running recording event to stop; its PREEMPTED record is
   * written when it returns. Returns whether it asked.
   */
  cancel(eventId: number): boolean {
    const r = this.active.get(eventId);
    if (!r) return false;
    r.cancelled = true;
    r.ev.requestPreempt();
    return true;
  }

  /** Recording events running now. */
  get runningRecordings(): number[] {
    return [...this.active.keys()];
  }

  protected override startEvent(event: Event, env: Env, args: unknown[]): void {
    if (!(event instanceof RecordingEvent)) return super.startEvent(event, env, args);
    event.dispatch(env, args); // inline: keeps the arguments; the quote is ignored
    const startedAt = this.now;
    const entry = { ev: event, cancelled: false };
    this.active.set(env.id, entry);
    this.live++;
    void this.runRecording(event, env, args, startedAt, entry);
  }

  private async runRecording(
    ev: RecordingEvent, env: Env, args: unknown[], startedAt: number, entry: { cancelled: boolean },
  ): Promise<void> {
    try {
      await Handoff.at("dispatch");
      let outcome: unknown;
      let failed = false;
      try {
        outcome = await ev.runOutcome(env, args);
      } catch (e) {
        failed = true;
        this.logger("error", `${this.name}: ${env.name}@${env.id} run_outcome failed`, e);
      }
      await Handoff.at("finish");
      this.active.delete(env.id);
      if (failed) return;
      const t = this.now;
      if (entry.cancelled) {
        this.recordings.append(record(env, ev, args, startedAt, t, PREEMPTED,
          { ...preemptFields(env, ev, t - startedAt), partial_outcome: outcome }));
      } else {
        this.recordings.append(record(env, ev, args, startedAt, t, outcome, {}));
      }
    } finally {
      this.live--;
    }
  }
}
