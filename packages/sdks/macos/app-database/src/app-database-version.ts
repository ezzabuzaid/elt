import { TargetGauge } from '@zukhruf/async';
import {
  type DataVersion,
  UnavailableError,
} from '@zukhruf/sqlite-data-version';

// What a change watcher reads of one store of an app. It opens the database
// at its first read, and again after the store was unavailable: not there, or
// replaced by its owner with one that this process cannot open.
export class AppDatabaseVersion
  extends TargetGauge<number>
  implements Disposable
{
  #state: VersionState;

  // open makes the DataVersion of the owner's kind.
  constructor(open: () => DataVersion) {
    super();
    this.#state = new Closed(open);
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

// Each read tries to open the database. One that fails its first read closes,
// and the next read opens it again.
class Closed implements VersionState {
  readonly #open: () => DataVersion;

  constructor(open: () => DataVersion) {
    this.#open = open;
  }

  read(): Opened {
    using opening = new DisposableStack();
    const opened = new Opened(this.#open, opening.use(this.#open()));
    opening.move();
    return opened;
  }

  after(): this {
    return this;
  }

  // Nothing is open.
  [Symbol.dispose](): void {}
}

// One reading of the open database. When the owner replaced it with one that
// this process cannot open, it closes and the next read opens it again.
class Opened implements VersionState {
  readonly current: number;
  readonly #open: () => DataVersion;
  readonly #version: DataVersion;

  constructor(open: () => DataVersion, version: DataVersion) {
    this.#open = open;
    this.#version = version;
    this.current = version.current;
  }

  read(): Opened {
    return new Opened(this.#open, this.#version);
  }

  after(error: unknown): VersionState {
    if (!(error instanceof UnavailableError)) return this;
    this.#version[Symbol.dispose]();
    return new Closed(this.#open);
  }

  [Symbol.dispose](): void {
    this.#version[Symbol.dispose]();
  }
}
