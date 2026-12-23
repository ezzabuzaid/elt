import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readdirSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';

import { PresenceGroup, syncDirectory } from '@zukhruf/fs';

import type { PipelineClock } from '@eltjs/elt';

import { OpenDrafts } from './open-drafts.ts';

// A draft by its names, which stay right when the lake folder moves: the load
// that wrote it, and its file in the folder of that load.
export type DraftFile = { readonly load: string; readonly draft: string };

// The folder with a drafts folder for each load. The loads that run are a
// PresenceGroup in the same folder, which a load leaves with its process, also
// after a SIGKILL (ADR 0002). A load joins before it makes its folder, and no
// two loads take one name, so a folder whose load is no member belongs to a
// load that ended for good.
export class DraftsFolder {
  readonly #path: string;
  readonly #running: PresenceGroup;

  constructor(path: string) {
    this.#path = path;
    this.#running = new PresenceGroup(path);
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
    await using joined = new AsyncDisposableStack();
    joined.use(await this.#running.join(load, { clock }));
    const folder = join(this.#path, load);
    mkdirSync(folder);
    await syncDirectory(this.#path);
    await syncDirectory(dirname(this.#path));
    return new OpenDrafts(load, folder, joined.move());
  }

  // Whether the load of a name still runs.
  runs(load: string): boolean {
    return this.#running.has(load);
  }

  // The loads that ended and left their drafts folder.
  ended(): readonly string[] {
    return readdirSync(this.#path, { withFileTypes: true })
      .filter((entry) => entry.isDirectory() && !this.runs(entry.name))
      .map(({ name }) => name);
  }

  // Removes the drafts folders of loads that ended, and then what the group
  // keeps of every load that ended.
  async remove(ended: readonly string[], clock: PipelineClock): Promise<void> {
    for (const load of ended)
      await rm(join(this.#path, load), { recursive: true, force: true });
    await this.#running.sweep({ clock });
  }
}
