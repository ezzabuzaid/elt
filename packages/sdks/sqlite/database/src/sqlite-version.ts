import { Gauge } from '@zukhruf/async';
import { DataVersion } from '@zukhruf/sqlite-data-version';

// What a change watcher reads of the file: the count of commits that other
// connections made, from PRAGMA data_version on a read-only connection of its
// own. A commit through a WAL that its writer keeps open moves no mtime, but
// it moves data_version. DataVersion opens its connection when it is made, so
// the gauge makes it at its first read: a file that cannot be opened fails
// that read alone, and the next read tries again (elt ADR 0020; the same
// deferral as AppDatabaseVersion, docs/copied-checkpoint-adapters.md).
export class SQLiteVersion extends Gauge<number> implements Disposable {
  #state: Closed | Opened;

  constructor(path: string) {
    super();
    this.#state = new Closed(path);
  }

  protected async read(): Promise<number> {
    const opened = this.#state.open();
    this.#state = opened;
    return opened.version.current;
  }

  [Symbol.dispose](): void {
    this.#state[Symbol.dispose]();
  }
}

// No read has opened the file yet.
class Closed implements Disposable {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  open(): Opened {
    return new Opened(new DataVersion(this.#path));
  }

  [Symbol.dispose](): void {}
}

class Opened implements Disposable {
  readonly version: DataVersion;

  constructor(version: DataVersion) {
    this.version = version;
  }

  open(): Opened {
    return this;
  }

  [Symbol.dispose](): void {
    this.version[Symbol.dispose]();
  }
}
