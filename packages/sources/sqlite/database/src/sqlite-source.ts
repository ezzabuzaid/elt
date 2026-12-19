import {
  Catalog,
  type CopyConfiguration,
  type ExtractionCoverage,
  type FailureType,
  Source,
  type SourceMessage,
  Stream,
  validateRecords,
} from '@eltjs/elt';
import {
  SQLiteChangedError,
  SQLiteDatabase,
  type SQLiteRead,
} from '@eltjs/sdk-sqlite-database';

import { TableFields } from './sqlite-fields.ts';

export type SQLiteSourceOptions = {
  readonly path: string;
  readonly name: string;
};

// The read of one run: one snapshot of the file, shared by every stream.
class OpenRead implements AsyncDisposable {
  readonly read: SQLiteRead;

  constructor(read: SQLiteRead) {
    this.read = read;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.read[Symbol.dispose]();
  }
}

// One SQLite database file. Each user table is a stream named after the
// table. The identity is the name the host gives the database, never its
// path, so a file moved to another folder keeps its checkpoints.
export class SQLiteSource extends Source<OpenRead> {
  readonly identity: string;
  protected catalog = new Catalog([]);
  #fields: ReadonlyMap<string, TableFields> = new Map();
  readonly #database: SQLiteDatabase;

  constructor({ path, name }: SQLiteSourceOptions) {
    super();
    this.identity = `sqlite:${name}`;
    this.#database = new SQLiteDatabase(path);
  }

  override async discover({
    signal,
  }: {
    readonly signal: AbortSignal;
  }): Promise<Catalog> {
    const tables = this.#database
      .tables({ signal })
      .map((table) => new TableFields(table));
    this.#fields = new Map(tables.map((fields) => [fields.table.name, fields]));
    this.catalog = new Catalog(
      tables.map(
        (fields) =>
          new Stream({
            name: fields.table.name,
            jsonSchema: {
              type: 'object',
              description: `The rows of the SQLite table ${fields.table.name}.`,
              properties: fields.properties,
            },
            supportedSyncModes: ['full_refresh'],
          }),
      ),
    );
    return this.catalog;
  }

  protected override async open() {
    return new OpenRead(this.#database.read());
  }

  override coverage(stream: Stream): ExtractionCoverage {
    return {
      description: `Every row of the SQLite table ${stream.name}`,
      selection: { table: stream.name },
    };
  }

  // A file that changed since its discovery reads again after a new one.
  override failureType(error: unknown): FailureType {
    return error instanceof SQLiteChangedError
      ? 'transient'
      : super.failureType(error);
  }

  override async currentAsOf() {
    return null;
  }

  override changeSignals() {
    return [];
  }

  protected override async *extract(
    { stream }: CopyConfiguration,
    _state: unknown,
    _partition: unknown,
    { read }: OpenRead,
  ): AsyncIterable<SourceMessage> {
    const fields = this.#fields.get(stream.name);
    if (fields === undefined)
      throw new TypeError(`Stream ${stream.name} was not discovered`);
    for (const row of read.rows(fields.table)) {
      const [data] = validateRecords(
        stream,
        [fields.record(row)],
        'SQLiteSource',
      );
      yield { stream: stream.name, data };
    }
  }
}
