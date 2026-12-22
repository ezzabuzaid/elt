import { type FSWatcher, watch } from 'node:fs';

import type { Folder } from './folder.ts';

// Counts the change events of one folder, over every watcher that it opens.
export class WatchedFolder implements Disposable {
  readonly #folder: Folder;
  #events = 0;
  #state: WatchState;

  constructor(folder: Folder) {
    this.#folder = folder;
    this.#state = this.#unwatched();
  }

  // Watches the folder that is at the path now, so one that comes back, or
  // that takes the place of another, gets a new watcher.
  async version(): Promise<string> {
    const presence = await this.#folder.presence();
    this.#state = this.#state.at(presence);
    return `${this.#events}:${presence}`;
  }

  [Symbol.dispose](): void {
    this.#state.close();
    this.#state = new Disposed();
  }

  #unwatched(): Unwatched {
    return new Unwatched((presence) => {
      const watcher = watch(this.#folder.path, { recursive: true }, () => {
        this.#events += 1;
      });
      const watching = new Watching(watcher, presence, () => this.#unwatched());
      // Events can be lost with the watcher, so its failure is a change too.
      watcher.on('error', () => {
        this.#events += 1;
        watching.close();
        if (this.#state === watching) this.#state = this.#unwatched();
      });
      return watching;
    });
  }
}

interface WatchState {
  // The state for a folder with this presence.
  at(presence: string): WatchState;
  close(): void;
}

class Unwatched implements WatchState {
  readonly #open: (presence: string) => Watching;

  constructor(open: (presence: string) => Watching) {
    this.#open = open;
  }

  at(presence: string): WatchState {
    return presence === 'unavailable' ? this : this.#open(presence);
  }

  close(): void {}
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

  at(presence: string): WatchState {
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
