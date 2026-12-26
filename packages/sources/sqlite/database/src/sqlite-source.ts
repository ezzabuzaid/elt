import {
  Catalog,
  type ChangeSignal,
  type CopyConfiguration,
  type ExtractionCoverage,
  type FailureType,
  type PartitionStates,
  Source,
  type SourceMessage,
  type Stream,
  type Upstream,
} from '@eltjs/elt';
import {
  SQLiteChangedError,
  SQLiteHotJournalError,
  type SQLiteRead,
  SQLiteUnavailableError,
  SQLiteVersion,
  openSQLiteRead,
} from '@eltjs/sdk-sqlite-database';

import { TableFields } from './sqlite-fields.ts';
import {
  FullRefreshStream,
  type SQLiteStream,
  SnapshotStream,
} from './sqlite-streams.ts';

export type SQLiteSourceOptions = {
  readonly path: string;
  readonly name: string;
};

// One SQLite database file. Each user table, view and virtual table is a
// stream named after it: a snapshot stream when a table declares a key, else
// a full refresh. The identity is the name the host gives the database, never
// its path, so a file moved to another folder keeps its checkpoints.
export class SQLiteSource extends Source<SQLiteRead> {
  readonly identity: string;
  protected catalog = new Catalog([]);
  protected override readonly configErrors = [SQLiteUnavailableError];
  #streams: ReadonlyMap<string, SQLiteStream> = new Map();
  readonly #path: string;

  constructor({ path, name }: SQLiteSourceOptions) {
    super();
    this.identity = `sqlite:${name}`;
    this.#path = path;
  }

  override async discover({
    signal,
  }: {
    readonly signal: AbortSignal;
  }): Promise<Catalog> {
    using read = await openSQLiteRead(this.#path);
    const streams = read.relations({ signal }).map((relation) => {
      const fields = new TableFields(relation);
      return fields.primaryKey.length > 0
        ? new SnapshotStream(fields)
        : new FullRefreshStream(fields);
    });
    this.#streams = new Map(streams.map((table) => [table.stream.name, table]));
    this.catalog = new Catalog(streams.map(({ stream }) => stream));
    return this.catalog;
  }

  // One read per run, shared by every stream, so their tables agree.
  protected override async open() {
    return openSQLiteRead(this.#path);
  }

  override coverage(stream: Stream): ExtractionCoverage {
    return this.#table(stream.name).coverage();
  }

  // A file that changed since its discovery reads again after a new one, and
  // a file with a hot journal once its app opens it again.
  override failureType(error: unknown): FailureType {
    return error instanceof SQLiteChangedError ||
      error instanceof SQLiteHotJournalError
      ? 'transient'
      : super.failureType(error);
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // One signal over every stream: a commit to the file can change any table.
  // A data_version read is local, so a check that takes the whole interval
  // is stuck.
  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return [
      {
        gauge: new SQLiteVersion(this.#path),
        streams,
        interval: 1000,
        timeout: 1000,
      },
    ];
  }

  protected override extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: unknown,
    read: SQLiteRead,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncIterable<SourceMessage> {
    return this.#table(configuration.stream.name).extract(
      configuration,
      read,
      states,
      signal,
    );
  }

  #table(name: string): SQLiteStream {
    const table = this.#streams.get(name);
    if (table === undefined)
      throw new TypeError(`Stream ${name} was not discovered`);
    return table;
  }
}
