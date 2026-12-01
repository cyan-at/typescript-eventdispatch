/**
 * The core level (spec trunk.md#eventdispatch, core.md): events, the
 * blackboard, and EventDispatch. Web-standard JavaScript only.
 */

/** The spec version this library implements (major.minor). */
export const SPEC_VERSION = "0.3";

/** A queue item: `[name, ...tokens]`, as decoded from JSON. */
export type Item = unknown[];

/**
 * The blackboard (spec trunk.md#the-blackboard): a plain object, as the
 * reference's dict. It is the registry (`blackboard["FxLog"] = FxLog`) and
 * holds each dispatch's `<name>_queue`, `<name>_cv`, `<name>_hb` and
 * `<name>_dispatch`.
 */
export type Blackboard = Record<string, any>;

/** Builds an item. */
export function item(name: string, ...tokens: unknown[]): Item {
  return [name, ...tokens];
}

/**
 * An event (spec trunk.md#events). Subclasses override `dispatch` and
 * `finish`, and may override the static `deserialize`.
 *
 * `dispatch` runs in the event's own task; `finish` runs when it returns
 * and is the only place that decides what is dispatched next. On the sim
 * clock, `dispatch` returns the event's duration.
 */
export abstract class Event {
  /** Overrides the class name in records (useful under minification). */
  static eventName?: string;

  readonly eventId: number;
  blackboard: Blackboard | null;
  eventDispatch: EventDispatch | null = null;
  /** @internal set when dispatch failed */
  dispatchFailed = false;

  constructor(eventId: number, blackboard: Blackboard | null = null) {
    this.eventId = eventId;
    this.blackboard = blackboard;
  }

  /** The id this dispatch knows the event by. */
  getId(): number {
    return this.eventId;
  }

  /**
   * Turns an item's tokens into `[constructor args, dispatch args]`, or
   * throws to reject the item. The default reserves an id and rejects an
   * item with no tokens.
   */
  static deserialize(ed: EventDispatch, blackboard: Blackboard, tokens: unknown[]): [unknown[], unknown[]] {
    if (tokens.length < 1) throw new Error("not enough tokens");
    return [[ed.reserveEventId(), blackboard], tokens];
  }

  abstract dispatch(ed: EventDispatch, ...args: any[]): unknown;
  abstract finish(ed: EventDispatch, ...args: any[]): unknown;
}

/** The reference's `CommonEvent`: an Event with the queue's conventions. */
export const CommonEvent = Event;

/** An event class: what the blackboard registers under a name. */
export type EventClass = {
  new (...ctorArgs: any[]): Event;
  deserialize(ed: EventDispatch, blackboard: Blackboard, tokens: unknown[]): [unknown[], unknown[]];
  eventName?: string;
};

/** The name a record uses for an event: its class's `eventName`, or its class name. */
export function eventNameOf(event: Event): string {
  const cls = event.constructor as EventClass;
  return cls.eventName ?? cls.name;
}

/**
 * The reference's `Condition` on one thread: `notify` wakes every task
 * waiting. `wait(seen)` resolves at once if a notify happened since
 * `generation` was read as `seen`, so a check-then-wait never loses one.
 */
export class Condition {
  generation = 0;
  private waiters: (() => void)[] = [];

  wait(seen = this.generation): Promise<void> {
    if (this.generation !== seen) return Promise.resolve();
    return new Promise((r) => this.waiters.push(r));
  }

  /** Waits for a notify, or `ms` milliseconds. */
  waitFor(ms: number, seen = this.generation): Promise<void> {
    if (this.generation !== seen) return Promise.resolve();
    return new Promise((r) => {
      const t = setTimeout(r, ms);
      this.waiters.push(() => {
        clearTimeout(t);
        r();
      });
    });
  }

  notify(): void {
    this.notifyAll();
  }

  notifyAll(): void {
    this.generation++;
    const w = this.waiters;
    this.waiters = [];
    for (const r of w) r();
  }
}

export type Level = "debug" | "warn" | "error";
export type Logger = (level: Level, message: string, error?: unknown) => void;

export const Loggers = {
  /** Warnings and errors to the console. */
  console: ((level, message, error) => {
    if (level === "debug") return;
    const text = `eventdispatch ${level}: ${message}` + (error === undefined ? "" : `: ${String(error)}`);
    if (level === "error") console.error(text);
    else console.warn(text);
  }) as Logger,
  /** Logs nothing. */
  discard: (() => {}) as Logger,
};

/**
 * The seam stress tests use: `hook` is awaited wherever work moves
 * between tasks. Random delays there must never change an outcome.
 */
/** @internal A promise with its resolver; resolves once. */
export class Deferred<T> {
  readonly promise: Promise<T>;
  resolve!: (v: T) => void;
  settled = false;
  value: T | undefined;
  constructor() {
    this.promise = new Promise<T>((r) => {
      this.resolve = (v: T) => {
        if (this.settled) return;
        this.settled = true;
        this.value = v;
        r(v);
      };
    });
  }
}

export const Handoff = {
  hook: null as null | ((site: string) => void | Promise<void>),
  /** @internal */
  async at(site: string): Promise<void> {
    const h = Handoff.hook;
    if (h) await h(site);
  },
};

/**
 * The root level (spec trunk.md#eventdispatch): `dispatch(event, ...args)`
 * starts the event in its own task; when its dispatch returns,
 * `dispatchFinish` calls finish (unless dispatch failed) and releases the
 * event id. While `dispatchSwitch` is off, `dispatch` refuses (throws).
 */
export class EventDispatch {
  blackboard: Blackboard | null = null;
  edId: string | null = null;
  dispatchSwitch = true;
  /** Live events by id (the reference's threadRegistry). */
  readonly threadRegistry = new Map<number, Promise<void>>();
  logger: Logger = Loggers.console;

  /** @internal */ eventIdPool: number[] = [];
  /** @internal */ eventIdCount = 0;

  constructor(blackboard?: Blackboard, edId?: string) {
    if (blackboard !== undefined && edId !== undefined) {
      this.blackboard = blackboard;
      this.edId = edId;
      blackboard[edId] = this; // register self on the blackboard
    }
  }

  /** Events dispatched whose finish has not returned. */
  get liveEvents(): number {
    return this.threadRegistry.size;
  }

  /** An id unique among live events; recycled. */
  reserveEventId(): number {
    return this.eventIdPool.pop() ?? this.eventIdCount++;
  }

  releaseEventId(eventId: number): void {
    this.eventIdPool.push(eventId);
  }

  dispatch(event: Event, ...args: unknown[]): void {
    if (!this.dispatchSwitch) throw new Error("dispatch switch is off");
    event.eventDispatch = this;
    const id = event.getId();
    const task = (async () => {
      await Handoff.at("dispatch"); // its own task: never inside the caller
      event.dispatchFailed = false;
      try {
        await event.dispatch(this, ...args);
      } catch (e) {
        event.dispatchFailed = true;
        this.logException("dispatch", event, e);
      }
      await Handoff.at("finish");
      await this.dispatchFinish(event, ...args);
    })();
    this.threadRegistry.set(id, task);
  }

  /** Unregisters the event, calls finish unless dispatch failed, releases the id. */
  async dispatchFinish(event: Event, ...args: unknown[]): Promise<void> {
    const id = event.getId();
    try {
      if (event.dispatchFailed) return;
      await event.finish(this, ...args);
    } catch (e) {
      this.logException("finish", event, e);
    } finally {
      this.threadRegistry.delete(id);
      this.releaseEventId(id);
    }
  }

  /** @internal */
  logException(stage: string, event: Event, e: unknown): void {
    this.logger("error", `${this.edId ?? this.constructor.name}: ${stage} ${eventNameOf(event)}@${event.getId()} raised`, e);
  }

  internalLog(message: string): void {
    this.logger("debug", `${this.edId ?? this.constructor.name}: ${message}`);
  }

  log(...args: unknown[]): void {
    this.logger("debug", args.map(String).join(" "));
  }
}
