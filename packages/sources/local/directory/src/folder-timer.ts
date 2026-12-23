import { Gauge, type PipelineClock } from '@eltjs/elt';

import type { Folder } from './folder.ts';

const minute = 60_000;

// The change signal of one folder on a system whose change events are not
// safe to use: its value moves every minute, and when the folder goes away or
// comes back.
export class FolderTimer extends Gauge<string> {
  // A check costs one open, and tells of a tick at once.
  readonly interval = 1000;
  readonly timeout = 1000;
  readonly #folder: Folder;
  readonly #clock: PipelineClock;

  constructor(folder: Folder, clock: PipelineClock) {
    super();
    this.#folder = folder;
    this.#clock = clock;
  }

  protected async read(): Promise<string> {
    const presence = await this.#folder.presence();
    return `${Math.floor(this.#clock.Date.now() / minute)},${presence}`;
  }
}
