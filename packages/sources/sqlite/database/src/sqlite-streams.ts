import { ClosedWorld } from '@zukhruf/snapshot-differential';

import {
  type CopyConfiguration,
  type ExtractionCoverage,
  type PartitionStates,
  type SourceMessage,
  Stream,
  type SyncMode,
  diffSnapshot,
  validateRecords,
} from '@eltjs/elt';
import type { SQLiteRead } from '@eltjs/sdk-sqlite-database';

import type { TableFields } from './sqlite-fields.ts';

// One relation's stream: its declaration, and a read of every row of it.
// Each kind decides what a read of those rows emits.
export abstract class SQLiteStream {
  readonly stream: Stream;
  protected readonly fields: TableFields;

  constructor(
    fields: TableFields,
    declarations: {
      readonly supportedSyncModes: readonly SyncMode[];
      readonly primaryKey?: readonly string[];
      readonly sourceDefinedCursor?: true;
      readonly emitsDeletes?: true;
    },
  ) {
    this.fields = fields;
    this.stream = new Stream({
      name: fields.relation.name,
      jsonSchema: {
        type: 'object',
        description: `The rows of the SQLite ${fields.relation.kind} ${fields.relation.name}.`,
        properties: fields.properties,
      },
      ...declarations,
    });
  }

  coverage(): ExtractionCoverage {
    return {
      description: `Every row of the SQLite ${this.fields.relation.kind} ${this.stream.name}`,
      selection: { table: this.stream.name },
    };
  }

  protected *records(read: SQLiteRead): Generator<Record<string, unknown>> {
    for (const row of read.rows(this.fields.relation))
      yield* validateRecords(
        this.stream,
        [this.fields.record(row)],
        'SQLiteSource',
      );
  }

  abstract extract(
    configuration: CopyConfiguration,
    read: SQLiteRead,
    states: PartitionStates,
    signal: AbortSignal | undefined,
  ): AsyncIterable<SourceMessage>;
}

// A table with no key, a view or a virtual table: no change applies by key,
// so every read takes every row and a copy replaces what it loaded. The rowid
// is no key: VACUUM renumbers it in a table without an INTEGER PRIMARY KEY.
export class FullRefreshStream extends SQLiteStream {
  constructor(fields: TableFields) {
    super(fields, { supportedSyncModes: ['full_refresh'] });
  }

  async *extract(
    _configuration: CopyConfiguration,
    read: SQLiteRead,
  ): AsyncIterable<SourceMessage> {
    for (const data of this.records(read))
      yield { stream: this.stream.name, data };
  }
}

// A table with a declared key: SQLite has no change feed, so every read takes
// every row, and an incremental copy compares the read with the snapshot in
// its checkpoint: it writes only the rows that are new or changed and deletes
// the keys the read no longer lists.
export class SnapshotStream extends SQLiteStream {
  constructor(fields: TableFields) {
    super(fields, {
      supportedSyncModes: ['full_refresh', 'incremental'],
      primaryKey: fields.primaryKey,
      sourceDefinedCursor: true,
      emitsDeletes: true,
    });
  }

  extract(
    configuration: CopyConfiguration,
    read: SQLiteRead,
    states: PartitionStates,
    signal: AbortSignal | undefined,
  ): AsyncIterable<SourceMessage> {
    return diffSnapshot(configuration, this.records(read), states, {
      policy: new ClosedWorld(),
      signal,
    });
  }
}
