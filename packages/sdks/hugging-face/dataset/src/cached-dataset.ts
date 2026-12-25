import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

import { absolutePath } from './absolute-path.ts';
import { isCommit } from './commit.ts';
import type { DatasetDisk } from './dataset-disk.ts';
import type { DatasetListing } from './dataset-listing.ts';
import { type DatasetOrigin, HfDownload } from './dataset-origin.ts';
import type { DatasetReference } from './dataset-reference.ts';
import { HuggingFaceDataset } from './hugging-face-dataset.ts';
import { posixQuote } from './posix-quote.ts';

export interface CachedDatasetOptions {
  // The absolute path of the hub cache, such as `~/.cache/huggingface/hub` with
  // the home folder written out.
  readonly cache: string;
  // `<owner>/<name>`.
  readonly repository: string;
  // A branch or a tag, which each pass resolves again, or a commit of 40 digits.
  readonly revision: string;
}

// One revision of a dataset in the hub cache, where `hf download` puts it.
export class CachedDataset extends HuggingFaceDataset {
  // As the caller asked for it: a branch or a tag stays one here.
  readonly revision: string;
  protected readonly reference: DatasetReference;
  protected readonly origin: DatasetOrigin;
  readonly #folder: string;

  constructor({ cache, repository, revision }: CachedDatasetOptions) {
    super();
    if (!/^[\w.-]+\/[\w.-]+$/.test(repository))
      throw new TypeError(
        `The repository ${JSON.stringify(repository)} is not "<owner>/<name>", such as "google-research-datasets/mbpp"`,
      );
    if (revision.split('/').some((part) => ['', '.', '..'].includes(part)))
      throw new TypeError(
        `The revision ${JSON.stringify(revision)} is not a branch, a tag or a commit, such as "main"`,
      );
    const hub = absolutePath(cache);
    // `repo_folder_name` of huggingface_hub (docs/copied-code.md).
    this.#folder = join(hub, `datasets--${repository.replace('/', '--')}`);
    this.revision = revision;
    this.reference = { kind: 'cached', repository, revision };
    this.origin = new HfDownload(
      `hf download ${repository} --repo-type dataset --revision ${posixQuote(revision)} --cache-dir ${posixQuote(hub)}`,
    );
  }

  protected async find(disk: DatasetDisk): Promise<DatasetListing> {
    const commit = await this.#commit(disk);
    const root = join(this.#folder, 'snapshots', commit);
    return this.listCommit(
      disk,
      { root, commit, trees: join(this.#folder, 'trees') },
      () => true,
    );
  }

  async #commit(disk: DatasetDisk): Promise<string> {
    if (isCommit(this.revision)) return this.revision;
    const ref = join(this.#folder, 'refs', this.revision);
    const commit = (await disk.ask(() => readFile(ref, 'utf8'))).trim();
    if (!isCommit(commit))
      throw disk.origin.unavailable(
        `the ref ${JSON.stringify(ref)} has no commit`,
      );
    return commit;
  }
}
