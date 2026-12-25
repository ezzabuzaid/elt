import { realpath } from 'node:fs/promises';
import { sep } from 'node:path';

import { absolutePath } from './absolute-path.ts';
import { isCommit } from './commit.ts';
import { DatasetDisk } from './dataset-disk.ts';
import type { DatasetListing } from './dataset-listing.ts';
import { type DatasetOrigin, WrittenFolder } from './dataset-origin.ts';
import type { DatasetReference } from './dataset-reference.ts';
import { DatasetUnavailableError } from './dataset-unavailable-error.ts';
import { HuggingFaceDataset } from './hugging-face-dataset.ts';
import { LocalDownloads } from './local-downloads.ts';
import { WrittenFiles } from './written-files.ts';

const asCached = '`new CachedDataset({ cache, repository, revision })`';

// A dataset in a plain folder: the `--local-dir` of `hf download`, or a folder
// that another program wrote.
export class DatasetFolder extends HuggingFaceDataset {
  protected readonly reference: DatasetReference;
  // Until a pass finds what `hf` left in the folder, nothing says that it
  // downloaded it.
  protected readonly origin: DatasetOrigin;
  readonly #root: string;

  // An absolute path with no `..`.
  constructor(root: string) {
    super();
    this.#root = absolutePath(root);
    if (isInSnapshot(this.#root))
      throw new TypeError(
        `The folder ${JSON.stringify(this.#root)} is a snapshot of a hub cache: read it with ${asCached}`,
      );
    this.reference = { kind: 'folder', root: this.#root };
    this.origin = new WrittenFolder(this.#root);
  }

  protected async find(disk: DatasetDisk): Promise<DatasetListing> {
    const folder = await disk.ask(() => realpath(this.#root));
    // A link can start to lead there at any time, so it is no mistake in the code.
    if (isInSnapshot(folder))
      throw new DatasetUnavailableError(
        `the folder ${JSON.stringify(this.#root)} leads to ${JSON.stringify(folder)}, a snapshot of a hub cache`,
        `Read it with ${asCached}`,
      );
    const downloads = new LocalDownloads(this.#root, disk);
    const commits = await downloads.commits();
    if (commits === undefined) return new WrittenFiles(this.#root, disk).list();
    // `hf` does not delete a file that a newer commit dropped, so the folder has
    // files that are not in the dataset any more.
    return this.listCommit(
      new DatasetDisk(commits.origin, disk.signal),
      { root: this.#root, commit: commits.current, trees: downloads.trees },
      (path) => commits.isOfCurrent(path),
    );
  }
}

// A snapshot has no sign that a download is running in it: its listing is beside
// the snapshots of the cache.
function isInSnapshot(path: string): boolean {
  return path
    .split(sep)
    .some(
      (part, place, parts) =>
        part === 'snapshots' && isCommit(parts[place + 1] ?? ''),
    );
}
