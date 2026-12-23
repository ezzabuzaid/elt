import { Gauge, type PipelineClock } from '@eltjs/elt';

import type { Folder } from './folder.ts';
import { WatchedFolder } from './watched-folder.ts';

const hour = 3_600_000;

// The change signal of one folder on macOS: its value moves with each change
// event, at the first check after a watch opens, when the folder goes away or
// comes back, and every hour, for an event that was lost.
export class FolderEvents extends Gauge<string> implements Disposable {
  // Holds many events of one burst for one pass.
  readonly interval = 10_000;
  readonly timeout = 10_000;
  readonly #folder: WatchedFolder;
  readonly #clock: PipelineClock;

  constructor(folder: Folder, clock: PipelineClock) {
    super();
    this.#folder = new WatchedFolder(folder);
    this.#clock = clock;
  }

  protected async read(): Promise<string> {
    const version = await this.#folder.version();
    return `${Math.floor(this.#clock.Date.now() / hour)},${version}`;
  }

  [Symbol.dispose](): void {
    this.#folder[Symbol.dispose]();
  }
}
