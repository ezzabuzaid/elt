import { Gauge, type PipelineClock } from '@eltjs/elt';

import type { Folder } from './folder.ts';

const minute = 60_000;

// The change signal of a system whose change events are not safe to use: its
// value moves every minute, and when a folder goes away or comes back.
export class FolderTimer extends Gauge<string> {
  // A check costs one open for each folder, and tells of a tick at once.
  readonly interval = 1000;
  readonly timeout = 1000;
  readonly #folders: readonly Folder[];
  readonly #clock: PipelineClock;

  constructor(folders: readonly Folder[], clock: PipelineClock) {
    super();
    this.#folders = folders;
    this.#clock = clock;
  }

  protected async read(): Promise<string> {
    const presences = await Promise.all(
      this.#folders.map((folder) => folder.presence()),
    );
    return [Math.floor(this.#clock.Date.now() / minute), ...presences].join();
  }
}
