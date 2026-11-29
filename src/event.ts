/**
 * Core types: items, events, the registry, the blackboard, logging and
 * the hand-off hook. Web-standard JavaScript only: no Node, Deno or Bun
 * APIs, so the library runs in browsers and every server runtime.
 */

import type { Dispatcher } from "./dispatcher.js";

/** The spec version this library implements (major.minor). */
export const SPEC_VERSION = "0.3";

/** A queue item: `[name, arg1, ...]`, as decoded from JSON. */
export type Item = unknown[];

/** Builds an item. */
export function item(name: string, ...args: unknown[]): Item {
  return [name, ...args];
}

/** What an event sees: its id, its registry name, the blackboard and its dispatcher. */
export class Env {
  /** @internal */
  constructor(
    readonly id: number,
    readonly name: string,
    readonly blackboard: Blackboard,
    readonly dispatcher: Dispatcher,
  ) {}

  /** Appends items to the dispatcher's queue in one batch. */
  enqueue(...items: Item[]): void {
    this.dispatcher.enqueue(...items);
  }
}

/**
 * An event (spec core.md#lifecycle). `dispatch` does the work in its
 * own task; `finish` runs when it returns, and is the only place that
 * decides what is dispatched next.
 *
 * An error thrown (or a rejected promise) in `dispatch` releases the
 * event without `finish`; one in `finish` is logged and the dispatcher
 * carries on.
 */
export interface Event {
  dispatch(env: Env, args: unknown[]): unknown;
  finish(env: Env, args: unknown[]): void | Promise<void>;
}

/** Turns an item's arguments into dispatch arguments, or throws to reject the item. */
export type Deserializer = (args: unknown[]) => unknown[];

export const Deserializers = {
  /** The default (spec queue.md#deserialize): arguments unchanged; rejects an item with none. */
  default: ((args) => {
    if (args.length === 0) throw new Error("item has no arguments");
    return args;
  }) as Deserializer,
  /** Accepts any arguments, including none (recording events use this). */
  anyArguments: ((args) => args) as Deserializer,
};

/** Maps names to event factories. */
export class Registry {
  private readonly map = new Map<string, { factory: () => Event; deserialize: Deserializer }>();

  register(name: string, factory: () => Event, deserialize: Deserializer = Deserializers.default): void {
    this.map.set(name, { factory, deserialize });
  }

  has(name: string): boolean {
    return this.map.has(name);
  }

  /** @internal Deserializes (rejecting before constructing), then constructs. */
  create(name: string, args: unknown[]): { event: Event; args: unknown[] } {
    const reg = this.map.get(name);
    if (!reg) throw new Error(`no event registered as "${name}"`);
    const dispatchArgs = reg.deserialize(args);
    return { event: reg.factory(), args: dispatchArgs };
  }
}

/** The key/value store shared by events and dispatchers (spec core.md#blackboard). */
export class Blackboard {
  private readonly map = new Map<string, unknown>();

  get<T = unknown>(key: string): T | undefined {
    return this.map.get(key) as T | undefined;
  }

  set(key: string, value: unknown): void {
    this.map.set(key, value);
  }

  has(key: string): boolean {
    return this.map.has(key);
  }

  delete(key: string): boolean {
    return this.map.delete(key);
  }

  /** Replaces a value with `f(old)`, and returns it. */
  update<T>(key: string, f: (old: T | undefined) => T): T {
    const v = f(this.map.get(key) as T | undefined);
    this.map.set(key, v);
    return v;
  }
}

export type Level = "debug" | "warn" | "error";

/** Where a dispatcher reports failures. */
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
 * between tasks (spec conformance/README.md#stress-mode). Random delays
 * there must never change an outcome. Null in production.
 */
export const Handoff = {
  hook: null as null | ((site: string) => void | Promise<void>),
  /** @internal */
  async at(site: string): Promise<void> {
    const h = Handoff.hook;
    if (h) await h(site);
  },
};

/** @internal A promise with its resolver. */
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

/** @internal Wakes whoever is waiting; a wait made after a notify waits for the next one. */
export class Signal {
  private d = new Deferred<void>();
  wait(): Promise<void> {
    return this.d.promise;
  }
  notify(): void {
    const d = this.d;
    this.d = new Deferred<void>();
    d.resolve();
  }
}
