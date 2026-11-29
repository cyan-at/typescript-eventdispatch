import { CSRelease, CSWait, CsState } from "./cs.js";
import type { CompositeSemaphore } from "./semaphore.js";
import {
  Blackboard,
  Deserializers,
  Env,
  Handoff,
  type Deserializer,
  type Event,
  type Item,
  type Logger,
  Loggers,
  Registry,
} from "./event.js";

/** Event ids are taken modulo this (spec queue.md#event-ids). */
export const MAX_EVENT_ID = 30000;

export interface DispatcherOptions {
  blackboard?: Blackboard;
  registry?: Registry;
  /** Enable the composite semaphore: registers CSWait and CSRelease, and runs the CS gate. */
  cs?: boolean;
  logger?: Logger;
}

/**
 * A queue dispatch (spec queue.md): drains its queue and dispatches
 * every item, each event in its own task. Everything runs on one
 * thread; an event that awaits never blocks another, but one that
 * computes without awaiting does, as any JavaScript would.
 */
export class Dispatcher {
  readonly name: string;
  readonly blackboard: Blackboard;
  readonly registry: Registry;
  /** The dispatch switch (spec core.md#dispatch-switch): while off, items are dropped. */
  switch = true;

  protected readonly logger: Logger;
  protected queue: Item[] = [];
  protected running = false;
  protected live = 0;
  protected nextId = 0;
  private wakeup: (() => void) | null = null;
  private loop: Promise<void> | null = null;
  /** @internal */
  readonly cs: CsState | null;

  constructor(name: string, options: DispatcherOptions = {}) {
    this.name = name;
    this.blackboard = options.blackboard ?? new Blackboard();
    this.registry = options.registry ?? new Registry();
    this.logger = options.logger ?? Loggers.console;
    this.cs = options.cs ? new CsState() : null;
    if (this.cs) {
      this.registry.register("CSWait", () => new CSWait(), Deserializers.anyArguments);
      this.registry.register("CSRelease", () => new CSRelease(), Deserializers.anyArguments);
    }
    this.blackboard.set(`${name}_dispatch`, this);
  }

  /** Items queued and not yet taken by a drain. */
  get queueLength(): number {
    return this.queue.length;
  }

  /** Events dispatched whose finish has not returned. */
  get liveEvents(): number {
    return this.live;
  }

  register(name: string, factory: () => Event, deserialize?: Deserializer): void {
    this.registry.register(name, factory, deserialize);
  }

  /** Appends items to the queue in one batch, and wakes the dispatch. */
  enqueue(...items: Item[]): void {
    if (items.length === 0) return;
    this.queue.push(...items);
    this.wake();
  }

  enqueueAll(items: Item[]): void {
    this.enqueue(...items);
  }

  /** Starts the drain loop (once). */
  start(): void {
    if (this.loop) return;
    this.running = true;
    this.loop = this.run().catch((e) => this.logger("error", `${this.name}: drain loop failed`, e));
  }

  /** Stops after the current drain. Events already dispatched are not interrupted. */
  stop(): void {
    this.running = false;
    this.wake();
  }

  /** Resolves once the drain loop has ended. */
  async join(): Promise<void> {
    await this.loop;
  }

  protected wake(): void {
    const w = this.wakeup;
    this.wakeup = null;
    w?.();
  }

  /** Resolves on the next enqueue or stop. */
  protected idle(): Promise<void> {
    return new Promise((r) => (this.wakeup = r));
  }

  // -- the drain loop ------------------------------------------------

  protected async run(): Promise<void> {
    while (this.running) {
      if (this.queue.length === 0) {
        await this.idle();
        continue;
      }
      const batch = this.queue;
      this.queue = [];
      const rest = this.cs ? await this.cs.gate(this, batch) : batch;
      for (const it of rest) this.dispatchItem(it);
    }
  }

  /**
   * Looks up, deserializes, constructs and dispatches one item; false
   * (logged) if it fails (spec queue.md#failed-items).
   * @internal
   */
  dispatchItem(it: Item): boolean {
    try {
      const { event, env, args } = this.prepare(it);
      this.startEvent(event, env, args);
      return true;
    } catch (e) {
      this.logger("warn", `${this.name}: item failed: ${JSON.stringify(it)}`, e);
      return false;
    }
  }

  /** Deserializes and constructs an item's event, and reserves its id; throws if it fails. */
  protected prepare(it: Item): { event: Event; env: Env; args: unknown[] } {
    if (!Array.isArray(it) || it.length === 0) throw new Error("empty item");
    const name = it[0];
    if (typeof name !== "string") throw new Error(`item name ${String(name)} is not a string`);
    const { event, args } = this.registry.create(name, it.slice(1));
    const id = this.nextId;
    this.nextId = (this.nextId + 1) % MAX_EVENT_ID;
    if (!this.switch) throw new Error("dispatch switch is off");
    return { event, env: new Env(id, name, this.blackboard, this), args };
  }

  /** Runs an event in its own task. */
  protected startEvent(event: Event, env: Env, args: unknown[]): void {
    this.live++;
    void this.runEvent(event, env, args);
  }

  /** Dispatch, then finish unless dispatch failed; the event is released either way. */
  protected async runEvent(event: Event, env: Env, args: unknown[]): Promise<void> {
    try {
      await Handoff.at("dispatch"); // its own task: never inside the drain
      const dispatched = await this.guard("dispatch", env, () => event.dispatch(env, args));
      await Handoff.at("finish");
      if (dispatched) await this.guard("finish", env, () => event.finish(env, args));
    } finally {
      this.live--;
    }
  }

  /** Runs `f`; logs and returns false if it throws or rejects. */
  protected async guard(stage: string, env: Env, f: () => unknown): Promise<boolean> {
    try {
      await f();
      return true;
    } catch (e) {
      this.logger("error", `${this.name}: ${env.name}@${env.id} ${stage} failed`, e);
      return false;
    }
  }

  /** Releases waiting CSWaits without their pending items (spec cs.md#clear): all, or those on left `key`. */
  clearCSWaits(key?: string): void {
    this.cs?.clear(key);
  }

  /** The composite semaphore registered for `left`, if any. */
  semaphore(left: string): CompositeSemaphore | undefined {
    return this.cs?.registry.get(left);
  }

  /** @internal */
  warn(message: string): void {
    this.logger("warn", `${this.name}: ${message}`);
  }
}
