import { readFile, readdir, stat } from 'node:fs/promises';
import { join, sep } from 'node:path';

import { isCommit } from './commit.ts';
import { DatasetDisk } from './dataset-disk.ts';
import {
  type DatasetOrigin,
  LocalDownload,
  StartedDownloads,
  UnnamedDownload,
  datasetPlaceholder,
  nameTheDataset,
} from './dataset-origin.ts';
import { DatasetUnavailableError } from './dataset-unavailable-error.ts';
import { posixQuote } from './posix-quote.ts';

const recordSuffix = '.metadata';
const listingSuffix = '.json';

// What `hf` recorded of one file when it brought it, or found it unchanged.
interface Download {
  readonly path: string;
  readonly commit: string;
  readonly time: number;
}

// The `.cache/huggingface` folder of a `--local-dir`, where `hf` records the
// commit of each file.
export class LocalDownloads {
  readonly trees: string;
  readonly #hub: string;
  readonly #records: string;
  readonly #command: string;
  readonly #disk: DatasetDisk;

  constructor(root: string, disk: DatasetDisk) {
    this.#hub = join(root, '.cache', 'huggingface');
    this.trees = join(this.#hub, 'trees');
    this.#records = join(this.#hub, 'download');
    this.#command = `hf download ${datasetPlaceholder} --repo-type dataset --local-dir ${posixQuote(root)}`;
    this.#disk = disk;
  }

  // undefined for a folder that `hf` downloaded nothing into. Its
  // `.cache/huggingface` can be there with only `upload` in it, the records of an
  // upload (`get_local_upload_paths` of huggingface_hub).
  async commits(): Promise<LocalCommits | undefined> {
    const entries = await this.#disk.askIfThere(() =>
      readdir(this.#records, { recursive: true }),
    );
    const trees = await this.#disk.askIfThere(() => readdir(this.trees));
    if (entries === undefined && trees === undefined) return undefined;
    const disk = new DatasetDisk(
      new UnnamedDownload(this.#command),
      this.#disk.signal,
    );
    const downloads = await Promise.all(
      (entries ?? [])
        .filter((entry) => entry.endsWith(recordSuffix))
        .map((entry) => this.#download(disk, entry)),
    );
    const [newest, ...others] = downloads
      .flat()
      .sort((one, other) => other.time - one.time);
    if (newest !== undefined)
      return new LocalCommits(
        newest.commit,
        [newest, ...others],
        new LocalDownload(
          this.#commandFor(newest.commit),
          newest.commit,
          this.#records,
        ),
      );
    const [started, ...earlier] = await this.#listed(disk, trees ?? []);
    if (started === undefined)
      // Nothing says whether `hf` or another program wrote the dataset.
      throw new DatasetUnavailableError(
        `${JSON.stringify(this.#hub)} has no listing, and no record of a downloaded file`,
        `Delete that folder when a program wrote the dataset, or download the dataset. ${nameTheDataset}: \`${this.#command}\``,
      );
    return new LocalCommits(started, [], this.#started(started, earlier));
  }

  #started(newest: string, earlier: readonly string[]): DatasetOrigin {
    const [second, ...others] = earlier.map((commit) => ({
      commit,
      command: this.#commandFor(commit),
    }));
    const first = { commit: newest, command: this.#commandFor(newest) };
    return second === undefined
      ? new UnnamedDownload(first.command)
      : new StartedDownloads([first, second, ...others]);
  }

  // With no revision, `hf` downloads main.
  #commandFor(commit: string): string {
    return `${this.#command} --revision ${commit}`;
  }

  // The commits that have a listing, the one with the newest first. A download of
  // the whole dataset, or of a part by `--include`, writes the listing before the
  // first record, so a listing with no record means that it has only started. `hf`
  // does not write a listing again that it has (_snapshot_download.py:285 of
  // huggingface_hub 2.7.0), so the newest one can be of an earlier download than
  // the last.
  async #listed(
    disk: DatasetDisk,
    trees: readonly string[],
  ): Promise<readonly string[]> {
    const listed = await Promise.all(
      trees
        .filter((name) => name.endsWith(listingSuffix))
        .map((name) => name.slice(0, -listingSuffix.length))
        .filter(isCommit)
        .map(async (commit) => ({
          commit,
          time: (
            await disk.ask(() =>
              stat(join(this.trees, `${commit}${listingSuffix}`)),
            )
          ).mtimeMs,
        })),
    );
    return listed
      .sort((one, other) => other.time - one.time)
      .map(({ commit }) => commit);
  }

  // Empty for a record that `hf` is writing now, which it leaves out too.
  // `hf` replaces a file (file_download.py:1538 of huggingface_hub 2.7.0) before
  // it writes the record (:1551): a pass between the two has new bytes at the old
  // commit. The next pass after the record corrects it. When the download stops
  // before the record, the folder stays so until the next download.
  async #download(disk: DatasetDisk, entry: string): Promise<Download[]> {
    const text = await disk.ask(() =>
      readFile(join(this.#records, entry), 'utf8'),
    );
    const [commit = '', , seconds = ''] = text.split('\n');
    const time = Number.parseFloat(seconds);
    if (!isCommit(commit) || Number.isNaN(time)) return [];
    const path = entry.slice(0, -recordSuffix.length).split(sep).join('/');
    return [{ path, commit, time }];
  }
}

// The commit that the last download brings, and the files that are of it.
class LocalCommits {
  readonly current: string;
  // What an error about the files of this commit says to do.
  readonly origin: DatasetOrigin;
  readonly #ofCurrent: ReadonlySet<string>;

  constructor(
    current: string,
    downloads: readonly Download[],
    origin: DatasetOrigin,
  ) {
    this.current = current;
    this.origin = origin;
    this.#ofCurrent = new Set(
      downloads
        .filter(({ commit }) => commit === current)
        .map(({ path }) => path),
    );
  }

  // False for a file that a newer download did not reach yet: its bytes can be
  // those of the commit before.
  isOfCurrent(path: string): boolean {
    return this.#ofCurrent.has(path);
  }
}
