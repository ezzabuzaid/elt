import { DatasetUnavailableError } from './dataset-unavailable-error.ts';
import { IncompleteDatasetError } from './incomplete-dataset-error.ts';
import { shownNames } from './shown-names.ts';

// What put a dataset on this disk, since that says how a reader repairs it.
export interface DatasetOrigin {
  unavailable(reason: string, options?: ErrorOptions): DatasetUnavailableError;
  incomplete(files: readonly string[]): IncompleteDatasetError;
}

export class HfDownload implements DatasetOrigin {
  readonly #command: string;

  constructor(command: string) {
    this.#command = command;
  }

  unavailable(reason: string, options?: ErrorOptions): DatasetUnavailableError {
    return new DatasetUnavailableError(
      reason,
      this.advise(`Download it with \`${this.#command}\`, or correct the path`),
      options,
    );
  }

  incomplete(files: readonly string[]): IncompleteDatasetError {
    const fix = this.advise(
      `Wait for the download to end, or run \`${this.#command}\``,
    );
    return new IncompleteDatasetError(
      `The dataset is not whole on this disk. Not downloaded yet, or changed during the read: ${shownNames(files)}. ${fix}`,
      files,
    );
  }

  protected advise(fix: string): string {
    return fix;
  }
}

// What a command has for the name of the dataset. `hf` 2.7.0 writes the name in no
// file of a `--local-dir`. A shell takes this as a plain word, and `<` and `>` as
// redirections.
export const datasetPlaceholder = 'OWNER/NAME';
export const nameTheDataset = `In the command that you run, put the name of the dataset in place of ${datasetPlaceholder}`;

// A `--local-dir`, whose command the reader completes.
export class UnnamedDownload extends HfDownload {
  protected override advise(fix: string): string {
    return `${nameTheDataset}. ${fix}`;
  }
}

// A `--local-dir` whose newest record says its commit. `hf download --revision`
// writes no record when every file has one of that commit already, so the record
// of another commit stays the newest one until somebody acts on it. So the command
// has to name the commit of that record: with no revision `hf` takes main, and
// changes nothing in a folder that has all of main.
export class LocalDownload extends UnnamedDownload {
  readonly #wayBack: string;

  constructor(command: string, commit: string, records: string) {
    super(command);
    this.#wayBack = `The newest record in ${JSON.stringify(records)} is of the commit ${commit}. To go back to another commit, put it in place of COMMIT: run the command with \`--revision COMMIT --force-download\` instead, or delete the records of ${commit} and run it with \`--revision COMMIT\``;
  }

  protected override advise(fix: string): string {
    return `${super.advise(fix)}. ${this.#wayBack}`;
  }
}

interface StartedDownload {
  readonly commit: string;
  readonly command: string;
}

// A `--local-dir` with the listings of two commits or more and no record: nothing
// says which of them the last download was of.
export class StartedDownloads implements DatasetOrigin {
  readonly #newest: StartedDownload;
  readonly #commits: string;
  readonly #commands: string;

  // The one whose listing is the newest first.
  constructor(
    downloads: readonly [
      StartedDownload,
      StartedDownload,
      ...StartedDownload[],
    ],
  ) {
    this.#newest = downloads[0];
    this.#commits = downloads.map(({ commit }) => commit).join(', ');
    this.#commands = downloads
      .map(({ command }) => `\`${command}\``)
      .join(' or ');
  }

  unavailable(reason: string, options?: ErrorOptions): DatasetUnavailableError {
    return new DatasetUnavailableError(
      reason,
      `${nameTheDataset}. Download the commit that you want with ${this.#commands}, or correct the path`,
      options,
    );
  }

  incomplete(files: readonly string[]): IncompleteDatasetError {
    return new IncompleteDatasetError(
      `The dataset is not whole on this disk. The folder has the listings of the commits ${this.#commits}, and no record that a file of any of them is there yet. Not downloaded yet of ${this.#newest.commit}, whose listing is the newest: ${shownNames(files)}. ${nameTheDataset}. Wait for the download to end, or run the command of the commit that you want: ${this.#commands}`,
      files,
    );
  }
}

// A folder with no trace of `hf download`. A download into it would make a commit
// say which files it has, and those of the program would be out of the dataset.
export class WrittenFolder implements DatasetOrigin {
  readonly #root: string;

  constructor(root: string) {
    this.#root = root;
  }

  unavailable(reason: string, options?: ErrorOptions): DatasetUnavailableError {
    return new DatasetUnavailableError(
      reason,
      'Bring the folder or its disk back, or correct the path',
      options,
    );
  }

  incomplete(files: readonly string[]): IncompleteDatasetError {
    return new IncompleteDatasetError(
      `The dataset in the folder ${JSON.stringify(this.#root)} changed during the read: ${shownNames(files)}. Wait for the program that writes it to end, or bring back a file that is gone`,
      files,
    );
  }
}
