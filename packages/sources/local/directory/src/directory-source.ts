import { basename, join } from 'node:path';

import { isErrno } from '@zukhruf/fs';
import { Coverage } from '@zukhruf/snapshot-differential';

import {
  Catalog,
  type ChangeSignal,
  type CopyConfiguration,
  type ExtractionCoverage,
  type FailureType,
  type FileStorage,
  type Partition,
  type PartitionStates,
  type PipelineClock,
  Source,
  type SourceMessage,
  type Stream,
  type Upstream,
  diffSnapshot,
} from '@eltjs/elt';

import { DirectoryUnavailableError } from './directory-unavailable-error.ts';
import { FileSelection } from './file-selection.ts';
import { filesStream } from './files-stream.ts';
import { FolderEvents } from './folder-events.ts';
import { parseFolderState } from './folder-state.ts';
import { FolderTimer } from './folder-timer.ts';
import { Folder } from './folder.ts';
import { ICloudFiles } from './icloud-files.ts';
import { type Availability, Listing } from './listing.ts';
import { LocalFiles } from './local-files.ts';
import { OriginalFiles } from './original-files.ts';
import { UnreadEntriesError } from './unread-entries-error.ts';

export { DirectoryUnavailableError, UnreadEntriesError };

export type DirectorySourceOptions = {
  readonly directories: readonly string[];
  readonly globs?: readonly string[];
  readonly exclude?: readonly string[];
};

// The files in folders on this machine. Each folder is a partition, and each
// pass lists it in full.
export class DirectorySource extends Source {
  readonly identity = 'local-directory';
  readonly files = filesStream;
  readonly originals: FileStorage;
  protected readonly catalog = new Catalog([filesStream]);
  protected override readonly configErrors = [
    DirectoryUnavailableError,
    UnreadEntriesError,
  ];
  readonly #folders: readonly Folder[];
  readonly #selection: FileSelection;
  readonly #availability: Availability =
    process.platform === 'darwin' ? new ICloudFiles() : new LocalFiles();

  constructor({
    directories,
    globs = ['**'],
    exclude = [],
  }: DirectorySourceOptions) {
    super();
    this.#folders = directories.map((directory) => new Folder(directory));
    if (this.#folders.length === 0)
      throw new TypeError('A DirectorySource needs a folder');
    for (const [index, folder] of this.#folders.entries())
      for (const [other, { path }] of this.#folders.entries())
        if (index !== other && folder.holds(path))
          throw new TypeError(
            `The folder ${path} is given two times or is in another one: ${folder.path}`,
          );
    this.#selection = new FileSelection(globs, exclude);
    this.originals = new OriginalFiles(this.#folders);
  }

  protected override partitions(): readonly Partition[] {
    return this.#folders.map(({ path }) => ({ directory: path }));
  }

  override coverage(): ExtractionCoverage {
    return {
      description:
        'Every file in the selected folders, at any depth, that globs take and exclude does not. Symbolic links are not followed.',
      selection: {
        directories: this.#folders.map(({ path }) => path),
        globs: this.#selection.globs,
        exclude: this.#selection.exclude,
      },
    };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // A file can go away between its listing and its read, and the next listing
  // does not have it. An ENOENT of any other path, such as a program that a
  // parser runs, does not heal so.
  override failureType(error: unknown): FailureType {
    const path =
      Error.isError(error) && 'path' in error ? error.path : undefined;
    return isErrno(error, 'ENOENT') &&
      typeof path === 'string' &&
      this.#folders.some((folder) => folder.holds(path))
      ? 'transient'
      : super.failureType(error);
  }

  // One signal for each folder, so a folder that does not answer fails only
  // its own.
  //
  // The watcher of Node on Linux throws an error that no listener gets when a
  // folder becomes unreadable (ADR 0001).
  override changeSignals(
    streams: readonly Stream[],
    clock: PipelineClock,
  ): Iterable<ChangeSignal> {
    return this.#folders.map((folder) => {
      const gauge =
        process.platform === 'darwin'
          ? new FolderEvents(folder, clock)
          : new FolderTimer(folder, clock);
      const { interval, timeout } = gauge;
      return { gauge, streams, interval, timeout };
    });
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
    _context: AsyncDisposable,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const folder = this.#folders.find(
      ({ path }) => path === partition?.directory,
    );
    if (folder === undefined)
      throw new TypeError('The files stream is read once for each folder');
    const { fileReads } = configuration;
    const listing = new Listing(
      folder,
      this.#selection,
      this.#availability,
      await folder.stat(),
      parseFolderState(state),
      (path) => fileReads.some((read) => read.accepts(basename(path))),
      signal,
    );
    const messages = diffSnapshot(configuration, listing.records(), states, {
      policy: new Coverage(({ key }) => listing.covers(String(key.path))),
      signal,
    });
    for await (const message of messages) {
      if ('type' in message) {
        yield message.type === 'STATE'
          ? { ...message, state: listing.state }
          : message;
        continue;
      }
      if (fileReads.length === 0) {
        yield message;
        continue;
      }
      const { path, availableLocally } = message.data;
      yield {
        ...message,
        file: availableLocally ? join(folder.path, path) : null,
      };
    }
    if (listing.unread.length > 0)
      throw new UnreadEntriesError(folder.path, listing.unread);
  }
}
