import { type Blackboard, Condition, EventDispatch, type EventClass, type Item } from "./core.js";

/** Event ids cycle modulo this at the queue level (spec queue.md#event-ids). */
export const MAX_EVENT_ID = 30000;

/**
 * The queue level (spec trunk.md#blackboardqueuecved): the reference's
 * `BlackboardQueueCVED(blackboard, name)`. Producers append items to
 * `blackboard[name + "_queue"]` and call `blackboard[name + "_cv"].notify()`
 * (or use `enqueue`); `run` drains the whole queue each wake.
 *
 * Hooks, overridden by subclasses and branches: `idle`, `priorCb` (its
 * result is the gate verdict: `false` closes the gate this cycle), `drain`,
 * `doDispatch`, `postCb`, `afterDrain`. Any hook may be async.
 */
export class BlackboardQueueCVED extends EventDispatch {
  name!: string;
  hbKey!: string;
  cvName!: string;
  queueName!: string;
  /** @internal */ eventIdMax = 0;
  /** @internal */ running: Promise<void> | null = null;

  constructor(blackboard: Blackboard, name: string) {
    super(blackboard, name + "_dispatch");
    this.registerBlackboardAssets(blackboard, name);
  }

  /** Creates (if absent) `<name>_hb`, `<name>_cv` and `<name>_queue` on the blackboard. */
  registerBlackboardAssets(blackboard: Blackboard, name: string): void {
    this.name = name;
    this.hbKey = name + "_hb";
    if (!(this.hbKey in blackboard)) blackboard[this.hbKey] = true;
    this.cvName = name + "_cv";
    if (!(this.cvName in blackboard)) blackboard[this.cvName] = new Condition();
    this.queueName = name + "_queue";
    if (!(this.queueName in blackboard)) blackboard[this.queueName] = [];
  }

  /** Ids cycle modulo MAX_EVENT_ID. */
  override reserveEventId(): number {
    const x = this.eventIdMax;
    this.eventIdMax = (this.eventIdMax + 1) % MAX_EVENT_ID;
    return x;
  }

  override releaseEventId(_eventId: number): void {}

  // -- hooks ----------------------------------------------------------------

  /** True when there is no work, so `run` may wait. */
  idle(blackboard: Blackboard): boolean | Promise<boolean> {
    return blackboard[this.queueName].length === 0;
  }

  /** Before each drain; returning `false` closes the gate for this cycle. */
  priorCb(_blackboard: Blackboard): unknown {
    return undefined;
  }

  /** Takes every queued item, in order, and passes each to `doDispatch`. */
  async drain(blackboard: Blackboard): Promise<void> {
    const queue: Item[] = blackboard[this.queueName];
    while (queue.length > 0) {
      const batch = queue.splice(0);
      for (const it of batch) {
        // awaited only when async: a synchronous doDispatch dispatches the
        // whole batch before any event's code runs
        let ok = this.doDispatch(blackboard, it);
        if (ok instanceof Promise) ok = await ok;
        if (!ok) {
          this.internalLog(`failed dispatching ${JSON.stringify(it)}`);
        }
      }
    }
  }

  /** Deserializes, constructs and dispatches one item; false (logged) on any failure. */
  doDispatch(blackboard: Blackboard, item: Item): boolean | Promise<boolean> {
    if (!Array.isArray(item) || item.length === 0) return false;
    try {
      const cls = blackboard[item[0] as string] as EventClass | undefined;
      if (typeof cls !== "function" || typeof cls.deserialize !== "function") {
        throw new Error(`no event class registered as ${JSON.stringify(item[0])}`);
      }
      const [ctorArgs, dispatchArgs] = cls.deserialize(this, blackboard, item.slice(1));
      this.dispatch(new cls(...ctorArgs), ...dispatchArgs);
      return true;
    } catch (e) {
      this.logger("warn", `${this.edId}: failed dispatch ${JSON.stringify(item)}`, e);
      return false;
    }
  }

  /** After the drain, in the same cycle. */
  postCb(_blackboard: Blackboard): unknown {
    return undefined;
  }

  /** Once per cycle, after the drain; `gateOpen` is priorCb's verdict. */
  afterDrain(_blackboard: Blackboard, _gateOpen: boolean): unknown {
    return undefined;
  }

  // -- the drain loop ---------------------------------------------------------

  /**
   * The drain loop: wait while `idle`, then one cycle — `priorCb`, and if
   * the gate is open `drain` and `postCb` — then `afterDrain`. Returns once
   * `<name>_hb` is false and there is no work left.
   */
  async run(blackboard: Blackboard, _prefix?: string): Promise<void> {
    const cv: Condition = blackboard[this.cvName];
    while (blackboard[this.hbKey]) {
      for (;;) {
        const seen = cv.generation;
        if (!(blackboard[this.hbKey] && (await this.idle(blackboard)))) break;
        await cv.wait(seen);
      }
      if (await this.idle(blackboard)) break; // woken by the shutdown, with no work left
      const gateOpen = (await this.priorCb(blackboard)) !== false;
      if (gateOpen) {
        await this.drain(blackboard);
        await this.postCb(blackboard);
      }
      await this.afterDrain(blackboard, gateOpen);
    }
  }

  // -- conveniences ---------------------------------------------------------

  /** Appends items to `<name>_queue` and notifies `<name>_cv`. */
  enqueue(...items: Item[]): void {
    if (items.length === 0) return;
    this.blackboard![this.queueName].push(...items);
    (this.blackboard![this.cvName] as Condition).notifyAll();
  }

  /** Wakes `run` to look at `idle` and the gate again. */
  notify(): void {
    (this.blackboard![this.cvName] as Condition).notifyAll();
  }

  get queueLength(): number {
    return this.blackboard![this.queueName].length;
  }

  /** Runs `run` as a task (once). */
  start(): void {
    if (this.running) return;
    this.blackboard![this.hbKey] = true;
    this.running = this.run(this.blackboard!).catch((e) => this.logger("error", `${this.edId}: run failed`, e));
  }

  /** Sets `<name>_hb` false and wakes `run`, which returns once idle. */
  stop(): void {
    this.blackboard![this.hbKey] = false;
    this.notify();
  }

  /** Resolves once `run` has returned. */
  async join(): Promise<void> {
    await this.running;
  }
}
