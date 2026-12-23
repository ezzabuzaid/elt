import { Gauge, type PipelineClock } from '@eltjs/elt';

import type { Folder } from './folder.ts';
import { WatchedFolder } from './watched-folder.ts';

const hour = 3_600_000;

// The change signal of macOS: its value moves with each change event, at the
// first check after a watch opens, when a folder goes away or comes back, and
// every hour, for an event that was lost.
export class FolderEvents extends Gauge<string> implements Disposable {
  // Holds many events of one burst for one pass.
  readonly interval = 10_000;
  readonly timeout = 10_000;
  readonly #folders: readonly WatchedFolder[];
  readonly #clock: PipelineClock;

  constructor(folders: readonly Folder[], clock: PipelineClock) {
    super();
    this.#folders = folders.map((folder) => new WatchedFolder(folder));
    this.#clock = clock;
  }

  protected async read(): Promise<string> {
    const versions = await Promise.all(
      this.#folders.map((folder) => folder.version()),
    );
    return [Math.floor(this.#clock.Date.now() / hour), ...versions].join();
  }

  [Symbol.dispose](): void {
    for (const folder of this.#folders) folder[Symbol.dispose]();
  }
}
