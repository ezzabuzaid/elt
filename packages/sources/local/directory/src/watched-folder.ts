import { type FSWatcher, watch } from 'node:fs';

import type { Check } from '@eltjs/elt';

import { FolderPresence } from './folder-presence.ts';
import type { Folder } from './folder.ts';

export type FolderVersion = readonly [
  events: number,
  presence: string | undefined,
];

// Counts the change events of one folder, over every watcher that it opens.
export class WatchedFolder implements Disposable {
  readonly #folder: Folder;
  readonly #presence: FolderPresence;
  #events = 0;
  #state: WatchState;

  constructor(folder: Folder) {
    this.#folder = folder;
    this.#presence = new FolderPresence(folder);
    this.#state = this.#unwatched();
  }

  // Watches the folder that is at the path now, so one that comes back, or
  // that takes the place of another, gets a new watcher.
  async version(check: Check): Promise<FolderVersion> {
    const presence = await this.#presence.value(check);
    this.#state = this.#state.at(presence);
    return [this.#events, presence];
  }

  [Symbol.dispose](): void {
    this.#state.close();
    this.#state = new Disposed();
  }

  #unwatched(): Unwatched {
    return new Unwatched((presence) => {
      const changed = () => {
        this.#events += 1;
      };
      const watcher = watch(this.#folder.path, { recursive: true }, changed);
      const watching = new Watching(watcher, presence, () => this.#unwatched());
      const opened = new Opened(watching, changed);
      // Events can be lost with the watcher, so its failure is a change too.
      watcher.on('error', () => {
        changed();
        watching.close();
        if (this.#state === opened || this.#state === watching)
          this.#state = this.#unwatched();
      });
      return opened;
    });
  }
}

interface WatchState {
  // The state for a folder with this presence.
  at(presence: string | undefined): WatchState;
  close(): void;
}

class Unwatched implements WatchState {
  readonly #open: (presence: string) => WatchState;

  constructor(open: (presence: string) => WatchState) {
    this.#open = open;
  }

  at(presence: string | undefined): WatchState {
    return presence === undefined ? this : this.#open(presence);
  }

  close(): void {}
}

// A watcher that no check has read since it opened. macOS starts to watch
// some time after watch() returns, and does not say when. A change before that
// gives no event, so the first check counts one.
class Opened implements WatchState {
  readonly #watching: Watching;
  readonly #changed: () => void;

  constructor(watching: Watching, changed: () => void) {
    this.#watching = watching;
    this.#changed = changed;
  }

  at(presence: string | undefined): WatchState {
    this.#changed();
    return this.#watching.at(presence);
  }

  close(): void {
    this.#watching.close();
  }
}

class Watching implements WatchState {
  readonly #watcher: FSWatcher;
  readonly #presence: string;
  readonly #unwatched: () => Unwatched;

  constructor(
    watcher: FSWatcher,
    presence: string,
    unwatched: () => Unwatched,
  ) {
    this.#watcher = watcher;
    this.#presence = presence;
    this.#unwatched = unwatched;
  }

  at(presence: string | undefined): WatchState {
    if (presence === this.#presence) return this;
    this.close();
    return this.#unwatched().at(presence);
  }

  close(): void {
    this.#watcher.close();
  }
}

// The pipeline abandons a read that takes too long, and such a read can end
// after the watch did: it opens no watcher then.
class Disposed implements WatchState {
  at(): WatchState {
    throw new Error('The watched folder was disposed');
  }

  close(): void {}
}
