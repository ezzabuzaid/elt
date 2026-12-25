import { TargetGauge } from '@zukhruf/async';
import { DataVersion, UnavailableError } from '@zukhruf/sqlite-data-version';

// What a change watcher reads of the file: the count of commits that other
// connections made, from PRAGMA data_version on a read-only connection of its
// own. A commit through a WAL that its writer keeps open moves no mtime, but
// it moves data_version. DataVersion opens its connection when it is made, so
// the gauge makes it at its first read, and again after the file was
// unavailable (the same deferral as AppDatabaseVersion,
// docs/copied-checkpoint-adapters.md). A file that is not there, or that this
// process cannot open, is unavailable: that is a change, and the read of its
// streams reports why.
export class SQLiteVersion extends TargetGauge<number> implements Disposable {
  #state: VersionState;

  constructor(path: string) {
    super();
    this.#state = new Closed(path);
  }

  protected async readTarget(): Promise<number> {
    try {
      const opened = this.#state.read();
      this.#state = opened;
      return opened.current;
    } catch (error) {
      this.#state = this.#state.after(error);
      throw error;
    }
  }

  protected unavailable(error: unknown): boolean {
    return error instanceof UnavailableError;
  }

  [Symbol.dispose](): void {
    this.#state[Symbol.dispose]();
  }
}

interface VersionState extends Disposable {
  read(): Opened;
  // The state after a read that failed with the error.
  after(error: unknown): VersionState;
}

// Each read tries to open the file. A connection that fails its first read
// closes, and the next read opens anew.
class Closed implements VersionState {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  read(): Opened {
    using opening = new DisposableStack();
    const opened = new Opened(
      this.#path,
      opening.use(new DataVersion(this.#path)),
    );
    opening.move();
    return opened;
  }

  after(): this {
    return this;
  }

  // Nothing is open.
  [Symbol.dispose](): void {}
}

// One reading of the open connection. When the file was replaced with one that
// this process cannot open, the connection closes and the next read opens anew.
class Opened implements VersionState {
  readonly current: number;
  readonly #path: string;
  readonly #version: DataVersion;

  constructor(path: string, version: DataVersion) {
    this.#path = path;
    this.#version = version;
    this.current = version.current;
  }

  read(): Opened {
    return new Opened(this.#path, this.#version);
  }

  after(error: unknown): VersionState {
    if (!(error instanceof UnavailableError)) return this;
    this.#version[Symbol.dispose]();
    return new Closed(this.#path);
  }

  [Symbol.dispose](): void {
    this.#version[Symbol.dispose]();
  }
}
