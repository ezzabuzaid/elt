import {
  Catalog,
  type ChangeSignal,
  type CopyConfiguration,
  type ExtractionCoverage,
  type PartitionStates,
  Source,
  type SourceMessage,
  type Stream,
  type Upstream,
  diffSnapshot,
} from '@eltjs/elt';
import {
  ArcSidebar,
  type ArcSidebarContent,
  StoreUnavailableError,
} from '@eltjs/sdk-arc-desktop';
import { arc } from '@eltjs/sdk-chromium-browser';
import type { ImportScope } from '@eltjs/source-apple-macos/import-scope';

import { SidebarItemsStream } from './streams/sidebar-items-stream.ts';
import { SpacesStream } from './streams/spaces-stream.ts';

const spacesReader = new SpacesStream();
const sidebarItemsReader = new SidebarItemsStream();
const readers = [spacesReader, sidebarItemsReader];
const catalog = new Catalog(readers.map((reader) => reader.describe()));

function readerOf(stream: Stream) {
  const reader = readers.find((reader) => reader.name === stream.name);
  if (reader === undefined)
    throw new TypeError(`Arc has no ${stream.name} stream`);
  return reader;
}

// How often a watch checks the file for a write.
const pollIntervalMs = 1000;

// One read of the sidebar file for a run, so items and the spaces they name
// come from one version of it.
class SidebarRead implements AsyncDisposable {
  readonly content: ArcSidebarContent;

  constructor(content: ArcSidebarContent) {
    this.content = content;
  }

  async [Symbol.asyncDispose]() {}
}

// Reads Arc's sidebar from the home folder `home`: the spaces, and the tabs,
// folders, notes and split views in them and in each profile's favorites.
// Arc's history is in its Chromium profiles, which source-chromium-browser
// reads.
export class ArcDesktopSource extends Source<SidebarRead> {
  readonly identity = 'arc-desktop';
  protected readonly catalog = catalog;
  readonly spaces = catalog.get(spacesReader.name);
  readonly sidebarItems = catalog.get(sidebarItemsReader.name);
  readonly scope: ImportScope;
  readonly #home: string;
  readonly #sidebar: ArcSidebar;

  constructor({ home, scope = {} }: { home: string; scope?: ImportScope }) {
    super();
    this.scope = scope;
    this.#home = home;
    this.#sidebar = new ArcSidebar(home);
    Object.freeze(this);
  }

  protected override async open(): Promise<SidebarRead> {
    return new SidebarRead(await this.#sidebar.read());
  }

  protected override readonly configErrors = [StoreUnavailableError];

  override coverage(): ExtractionCoverage {
    return {
      description:
        'Every space and item that Arc’s sidebar holds now, of the selected profiles. An item the user removed from the sidebar is deleted. Dates do not narrow the sidebar.',
      selection:
        this.scope.collectionIds === undefined
          ? {}
          : { collectionIds: this.scope.collectionIds },
    };
  }

  // Arc writes the sidebar only while it runs, and syncs it with other
  // devices only then. So while Arc is closed, the sidebar stays as of when
  // Arc last wrote it or any store of its profiles.
  override async upstream(): Promise<Upstream> {
    // Asked first, so what Arc writes as it quits is in its last write.
    const running = arc.running(this.#home);
    const saved = await this.#sidebar.lastWrite();
    if (running) return { kind: 'live' };
    return {
      kind: 'stopped',
      at: this.#lastWrite(saved),
      writer: { id: arc.bundle, name: arc.name },
    };
  }

  #lastWrite(saved: Date): Date {
    try {
      const written = arc.lastWrite(this.#home);
      return written > saved ? written : saved;
    } catch (error) {
      // No store of Arc's profiles is there, or this process may not read
      // them: the sidebar alone shows when Arc last wrote.
      if (error instanceof StoreUnavailableError) return saved;
      throw error;
    }
  }

  // One file, so a write wakes every stream; the snapshot diff writes
  // nothing when no record changed.
  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return [
      {
        gauge: this.#sidebar.version(),
        streams,
        interval: pollIntervalMs,
        // A local read: a check that takes the whole interval is stuck.
        timeout: pollIntervalMs,
      },
    ];
  }

  // The file is the whole sidebar now, so an item that left it was removed.
  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: null,
    read: SidebarRead,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const records: readonly Record<string, unknown>[] = readerOf(
      configuration.stream,
    ).records(read.content, this.scope);
    yield* diffSnapshot(configuration, records, states, {
      signal,
    });
  }
}
