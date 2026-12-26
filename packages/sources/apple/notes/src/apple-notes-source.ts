import type {
  ChangeSignal,
  CopyConfiguration,
  ExtractionCoverage,
  PartitionStates,
  SourceMessage,
  Stream,
  Upstream,
} from '@eltjs/elt';
import { Catalog, Source, diffSnapshot } from '@eltjs/elt';
import {
  NotesStore,
  StoreUnavailableError,
  notesApp,
} from '@eltjs/sdk-apple-notes';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';
import { localAppleStoreCoverage } from '@eltjs/source-apple-macos/local-apple-store-coverage';

import { AccountsStream } from './accounts-stream.ts';
import type { NotesReader } from './apple-notes-stream.ts';
import { AttachmentsStream } from './attachments-stream.ts';
import { FoldersStream } from './folders-stream.ts';
import { InlineAttachmentsStream } from './inline-attachments-stream.ts';
import { NotesScan } from './notes-scan.ts';
import { NotesStream } from './notes-stream.ts';

const readers = {
  accounts: new AccountsStream(),
  folders: new FoldersStream(),
  notes: new NotesStream(),
  inlineAttachments: new InlineAttachmentsStream(),
  attachments: new AttachmentsStream(),
} satisfies Record<string, NotesReader>;
const catalog = new Catalog(
  Object.values(readers).map((reader) => reader.describe()),
);
const readersByName = new Map<string, NotesReader>(
  Object.values(readers).map((reader) => [reader.name, reader]),
);
// How often a watch checks the store for commits.
const pollIntervalMs = 1000;

// Reads Notes' own store, NoteStore.sqlite, so Notes.app need not run. Only
// Notes.app syncs iCloud notes, so while Notes is closed the store stays as of
// Notes' last write.
export class AppleNotesSource extends Source<NotesScan> {
  readonly identity = 'apple-notes';
  protected readonly catalog = catalog;
  readonly accounts = catalog.get(readers.accounts.name);
  readonly folders = catalog.get(readers.folders.name);
  readonly notes = catalog.get(readers.notes.name);
  readonly inlineAttachments = catalog.get(readers.inlineAttachments.name);
  readonly attachments = catalog.get(readers.attachments.name);

  readonly path: string;
  readonly scope: ImportScope;
  readonly #store: NotesStore;

  constructor({ path, scope = {} }: { path: string; scope?: ImportScope }) {
    super();
    this.path = path;
    this.scope = scope;
    this.#store = new NotesStore(path);
    Object.freeze(this);
  }

  protected override async open(): Promise<NotesScan> {
    return new NotesScan(this.#store.open(), this.scope);
  }

  protected override readonly configErrors = [StoreUnavailableError];

  override coverage(_stream: Stream): ExtractionCoverage {
    return { ...localAppleStoreCoverage, selection: this.scope };
  }

  // Only Notes.app syncs iCloud notes, so while it is closed the store stays
  // as of when Notes last wrote it.
  override async upstream(): Promise<Upstream> {
    if (await notesApp.running()) return { kind: 'live' };
    return {
      kind: 'stopped',
      at: this.#store.lastWrite(),
      writer: { id: notesApp.id, name: notesApp.name },
    };
  }

  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return [
      {
        gauge: this.#store.version(),
        streams,
        interval: pollIntervalMs,
        // A data_version read is local: a check that takes the whole
        // interval is stuck.
        timeout: pollIntervalMs,
      },
    ];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: null,
    scan: NotesScan,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const { stream } = configuration;
    const reader = readersByName.get(stream.name);
    if (reader === undefined)
      throw new Error(`Apple Notes has no stream ${stream.name}`);
    const records = reader.read(scan);
    const messages = diffSnapshot(configuration, records, states, {
      signal,
    });
    for await (const message of messages) {
      if ('type' in message || configuration.fileReads.length === 0)
        yield message;
      else
        yield {
          ...message,
          file: reader.file(message.data, scan),
        };
    }
  }
}
