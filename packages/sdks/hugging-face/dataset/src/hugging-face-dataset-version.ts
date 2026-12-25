import { join } from 'node:path';

import { type Check, TargetGauge } from '@zukhruf/async';
import { FileStamps } from '@zukhruf/fs';

import { DatasetUnavailableError } from './dataset-unavailable-error.ts';
import type { HuggingFaceDataset } from './hugging-face-dataset.ts';

// What a change watcher reads of the dataset: its commit, its paths, those that
// are missing, and the stamp of each file. It opens no data file. The missing
// files are in it because `hf` brings an unchanged file of a `--local-dir` to a
// new commit with no write of the file, so no stamp says that the download ended.
export class HuggingFaceDatasetVersion extends TargetGauge<string> {
  readonly #dataset: HuggingFaceDataset;

  constructor(dataset: HuggingFaceDataset) {
    super();
    this.#dataset = dataset;
  }

  protected async readTarget({ signal }: Check): Promise<string> {
    const { root, commit, paths, missing } = await this.#dataset.list({
      signal,
    });
    const stamps = await FileStamps.read(paths.map((path) => join(root, path)));
    return JSON.stringify([commit, missing, String(stamps)]);
  }

  protected unavailable(error: unknown): boolean {
    return error instanceof DatasetUnavailableError;
  }
}
