import { type Check, Gauge, type PipelineClock } from '@eltjs/elt';

import { FolderPresence } from './folder-presence.ts';
import type { Folder } from './folder.ts';

const minute = 60_000;

// The change signal of one folder on a system whose change events are not
// safe to use: its value moves every minute, and when the folder goes away or
// comes back.
export class FolderTimer extends Gauge<
  readonly [minutes: number, presence: string | undefined]
> {
  // A check costs one open, and tells of a tick at once.
  readonly interval = 1000;
  readonly timeout = 1000;
  readonly #presence: FolderPresence;
  readonly #clock: PipelineClock;

  constructor(folder: Folder, clock: PipelineClock) {
    super();
    this.#presence = new FolderPresence(folder);
    this.#clock = clock;
  }

  protected async read(
    check: Check,
  ): Promise<readonly [minutes: number, presence: string | undefined]> {
    const presence = await this.#presence.value(check);
    return [Math.floor(this.#clock.Date.now() / minute), presence];
  }
}
