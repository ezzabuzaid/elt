import pMemoize from 'p-memoize';

import { TargetGauge } from '@eltjs/elt';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';
import { folderIdentity } from './folder-identity.ts';
import type { Folder } from './folder.ts';

// Which folder is at a path: a folder that goes away, comes back or gives its
// place to another one has another presence.
export class FolderPresence extends TargetGauge<string> {
  // A folder that does not answer, such as a network disk, is not asked again
  // meanwhile: each question holds one of the few threads that Node reads
  // every file with.
  readonly #identity: () => Promise<string>;

  constructor(folder: Folder) {
    super();
    this.#identity = pMemoize(async () => folderIdentity(await folder.stat()), {
      cache: false,
    });
  }

  protected readTarget(): Promise<string> {
    return this.#identity();
  }

  protected unavailable(error: unknown): boolean {
    return error instanceof DirectoryUnavailableError;
  }
}
