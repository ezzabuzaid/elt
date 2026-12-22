import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readdirSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';

import { Presence, syncDirectory } from '@zukhruf/fs';

import type { PipelineClock } from '@eltjs/elt';

import { OpenDrafts } from './open-drafts.ts';

// A draft by its names, which stay right when the lake folder moves: the load
// that wrote it, and its file in the folder of that load.
export type DraftFile = { readonly load: string; readonly draft: string };

const presenceSuffix = '.lock';

// The folder with a drafts folder for each load. A Presence beside the folder
// of a load tells other loads that it still runs, and the system ends it with
// the process, also after a SIGKILL (ADR 0002). The folder is made only while
// the presence is held, and no two loads take one name, so a folder whose
// presence is not held belongs to a load that ended for good.
export class DraftsFolder {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  create(): void {
    mkdirSync(this.#path, { recursive: true });
  }

  draft({ load, draft }: DraftFile): string {
    return join(this.#path, load, draft);
  }

  // Whether a draft was not renamed into its table yet.
  holds(draft: DraftFile): boolean {
    return existsSync(this.draft(draft));
  }

  // Starts a load, which runs until the result is disposed.
  async open(clock: PipelineClock): Promise<OpenDrafts> {
    const load = randomUUID();
    const lock = this.#presence(load);
    const presence = await Presence.open(lock, { clock });
    if (presence === undefined) throw new Error(`Another load holds ${lock}`);
    using opened = new DisposableStack();
    opened.use(presence);
    const folder = join(this.#path, load);
    mkdirSync(folder);
    await syncDirectory(this.#path);
    await syncDirectory(dirname(this.#path));
    opened.move();
    return new OpenDrafts(load, folder, presence, clock);
  }

  // Whether the load of a name still runs.
  runs(load: string): boolean {
    return Presence.check(this.#presence(load)) === 'present';
  }

  // The loads that ended and left their drafts folder.
  ended(): readonly string[] {
    return readdirSync(this.#path, { withFileTypes: true })
      .filter((entry) => entry.isDirectory() && !this.runs(entry.name))
      .map(({ name }) => name);
  }

  // Removes the drafts folders of loads that ended, and each presence that
  // nobody holds.
  async remove(ended: readonly string[], clock: PipelineClock): Promise<void> {
    for (const load of ended)
      await rm(join(this.#path, load), { recursive: true, force: true });
    for (const name of readdirSync(this.#path))
      if (name.endsWith(presenceSuffix))
        await Presence.removeIfEnded(join(this.#path, name), { clock });
  }

  #presence(load: string): string {
    return join(this.#path, `${load}${presenceSuffix}`);
  }
}
