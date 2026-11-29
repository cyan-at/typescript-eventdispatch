import { Deferred, Handoff } from "./event.js";

/** The round counter wraps here (spec cs.md#rounds). */
export const ROLLOVER = 100;

/** Thrown by acquire when the right is already waiting. */
export class RightWaitingError extends Error {
  constructor(id: string) {
    super(`right is already waiting: ${id}`);
    this.name = "RightWaitingError";
  }
}

/**
 * Releases every waiting right once each of its lefts has been
 * released in the current round (spec cs.md#composite-semaphore).
 *
 * The cut point: a right that acquires before a round completes is
 * released by it; one that acquires after waits for the next round.
 * Released rights are forgotten, so an identifier may acquire again.
 */
export class CompositeSemaphore {
  private readonly counters = new Map<string, number>();
  private tick = 1;
  private keyCount: number;
  private inRound = false;
  private roundDone = new Deferred<void>();
  private rights = new Map<string, Deferred<unknown>>();
  /** @internal CSWaits using this semaphore. */
  users = 0;

  constructor(lefts: Iterable<string>) {
    for (const l of lefts) this.counters.set(l, 0);
    this.keyCount = this.counters.size;
  }

  /** Advances k's counter to this round; false if already released this round. */
  private tickLeft(k: string): boolean {
    const v = this.counters.get(k)!;
    if (this.tick > v) {
      this.counters.set(k, v + 1);
      return true;
    }
    if (this.tick < v) {
      this.counters.set(k, 0); // the round counter wrapped
      return true;
    }
    return false;
  }

  /**
   * Releases left k for the current round. If that completes the
   * round, every waiting right is released with status (1 if none)
   * and a new round begins. A key that is not a left does nothing.
   */
  async release(k: string, status: unknown = null): Promise<void> {
    await Handoff.at("semaphore.release");
    this.releaseNow(k, status);
  }

  /** @internal release without the hand-off. */
  releaseNow(k: string, status: unknown): void {
    if (!this.counters.has(k) || !this.tickLeft(k)) return;
    this.inRound = true;
    if (this.keyCount > 0) this.keyCount--;
    if (this.keyCount > 0) return;
    // take exactly the rights waiting now, in O(1)
    const taken = this.rights;
    this.rights = new Map();
    this.tick = (this.tick + 1) % ROLLOVER;
    this.keyCount = this.counters.size;
    this.inRound = false;
    const finished = this.roundDone;
    this.roundDone = new Deferred<void>();
    const st = status ?? 1;
    for (const r of taken.values()) r.resolve(st);
    finished.resolve();
  }

  /**
   * Registers the right id and waits until a round releases it,
   * returning the round's status. onRegistered, if given, runs once
   * the right is waiting: a round that completes after it releases
   * this right.
   */
  async acquire(id: string, onRegistered?: () => void | Promise<void>): Promise<unknown> {
    await Handoff.at("semaphore.acquire");
    if (this.rights.has(id)) throw new RightWaitingError(id);
    const right = new Deferred<unknown>();
    this.rights.set(id, right);
    await onRegistered?.();
    return right.promise;
  }

  /** Whether the right id is waiting. */
  waiting(id: string): boolean {
    return this.rights.has(id);
  }

  /** @internal Releases every waiting right with status, without a round (clearing CS waits). */
  releaseAll(status: unknown): void {
    const taken = this.rights;
    this.rights = new Map();
    for (const r of taken.values()) r.resolve(status);
  }

  /** Adds a left; if a round is in progress, waits for it to end. */
  addLeft(k: string): Promise<void> {
    return this.betweenRounds(() => {
      if (!this.counters.has(k)) {
        this.counters.set(k, (((this.tick - 1) % ROLLOVER) + ROLLOVER) % ROLLOVER);
        this.keyCount++;
      }
    });
  }

  /** Removes a left (a key that is not a left does nothing); waits for a round in progress. */
  clearLeft(k: string): Promise<void> {
    return this.betweenRounds(() => {
      if (this.counters.delete(k)) this.keyCount--;
    });
  }

  private async betweenRounds(change: () => void): Promise<void> {
    while (this.inRound) await this.roundDone.promise;
    change();
  }
}
