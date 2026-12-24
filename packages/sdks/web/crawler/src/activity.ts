import { setImmediate } from 'node:timers/promises';

import { type Clock, isAttachable } from '@zukhruf/async';

/**
 * The work that a read has in flight: its requests and its readers' reads. A
 * clock that a test steps asks it before each move, so the real time of that
 * work takes no time on the clock. It is the second copy of the Activity of
 * `@zukhruf/sqlite-queue` (docs/copied-activity.md).
 */
export class Activity {
  #inFlight = 0;
  #started = 0;
  #waiters: (() => void)[] = [];

  /** Gives idle() to a clock that takes it, until the handle is disposed; null for any other clock, such as globalThis. */
  async attach(clock: Clock): Promise<AsyncDisposable | null> {
    return isAttachable(clock)
      ? await clock.attach({ idle: () => this.idle() })
      : null;
  }

  /** Runs work, which is in flight until it settles. */
  async run<T>(work: () => Promise<T> | T): Promise<T> {
    this.#start();
    try {
      return await work();
    } finally {
      this.#end();
    }
  }

  /**
   * Runs a wait on the clock inside the work of a run(), which is not in
   * flight meanwhile: the clock would wait for the work, and the work for the
   * clock.
   */
  async aside(wait: () => Promise<void>): Promise<void> {
    this.#end();
    try {
      await wait();
    } finally {
      this.#start();
    }
  }

  /** Resolves once nothing is in flight, true if it had to wait. */
  async idle(): Promise<boolean> {
    let waited = false;
    for (;;) {
      if (this.#inFlight > 0) {
        waited = true;
        const { promise, resolve }: PromiseWithResolvers<void> =
          Promise.withResolvers();
        this.#waiters.push(resolve);
        await promise;
        continue;
      }
      // Work that just ended goes on in microtasks and can start more work
      // before this turn of the event loop ends.
      const seen = this.#started;
      await setImmediate();
      if (this.#inFlight === 0 && this.#started === seen) return waited;
      waited = true;
    }
  }

  #start() {
    this.#inFlight++;
    this.#started++;
  }

  #end() {
    this.#inFlight--;
    if (this.#inFlight > 0) return;
    for (const resolve of this.#waiters.splice(0)) resolve();
  }
}
