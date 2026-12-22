import { randomUUID } from 'node:crypto';
import { mkdirSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

import { Presence, isErrno } from '@zukhruf/fs';

const presenceSuffix = '.lock';

// A pass that runs until it is disposed. name stays right when the lake folder
// moves.
export type RunningPass = AsyncDisposable & { readonly name: string };

// The folder with a Presence for each pass that runs, as DraftsFolder has one
// for each load: the system ends it with the process, also after a SIGKILL.
// No two passes take one name, so a name whose presence is not held belongs to
// a pass that ended for good.
export class PassesFolder {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  async start(): Promise<RunningPass> {
    const name = randomUUID();
    mkdirSync(this.#path, { recursive: true });
    const lock = this.#presence(name);
    // elt gives a history the time of each event and no clock. These waits are
    // for another process, for at most a second, so they are in real time.
    const presence = await Presence.open(lock, { clock: globalThis });
    if (presence === undefined) throw new Error(`Another pass holds ${lock}`);
    return {
      name,
      [Symbol.asyncDispose]: () => presence.remove({ clock: globalThis }),
    };
  }

  runs(name: string): boolean {
    return Presence.check(this.#presence(name)) === 'present';
  }

  // Removes each presence that nobody holds.
  async sweep(): Promise<void> {
    for (const file of this.#files())
      if (file.endsWith(presenceSuffix))
        await Presence.removeIfEnded(join(this.#path, file), {
          clock: globalThis,
        });
  }

  #files(): readonly string[] {
    try {
      return readdirSync(this.#path);
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return [];
      throw error;
    }
  }

  #presence(name: string): string {
    return join(this.#path, `${name}${presenceSuffix}`);
  }
}
