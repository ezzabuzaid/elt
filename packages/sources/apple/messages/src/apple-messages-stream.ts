import {
  type FieldSchema,
  Stream,
  type SyncMode,
  validateRecords,
} from '@eltjs/elt';
import type { ChatDatabase } from '@eltjs/sdk-apple-messages';

import type { MessageSelection, MessagesScan } from './messages-scan.ts';

// What the source needs from any Messages stream, whatever its rows.
export type MessagesReader = {
  readonly name: string;
  describe(): Stream;
  read(scan: MessagesScan): AsyncIterable<Record<string, unknown>>;
  file(record: Record<string, unknown>, home: string): string | null;
};

// A Messages stream: its description, and how its records come out of a
// run's chat.db snapshot. Reading is the same for every stream: read one row,
// keep it only if the import scope does, project it into records and validate
// each against the schema, then read the next, so a pass holds one row however
// long the history. Streams supply the rows, what the scope keeps and the
// projection.
export abstract class AppleMessagesStream<Row> {
  abstract readonly name: string;
  abstract readonly jsonSchema: {
    readonly type: 'object';
    readonly description: string;
    readonly properties: Readonly<Record<string, FieldSchema>>;
    readonly required: string[];
  };
  abstract readonly primaryKey: readonly string[];
  readonly supportedSyncModes: readonly SyncMode[] = Object.freeze([
    'full_refresh',
    'incremental',
  ]);
  // Every read is the whole store, so incremental copies diff snapshots.
  readonly sourceDefinedCursor = true;
  readonly emitsDeletes = true;
  readonly listsEveryRow = true;
  // A new Stream each call: the source asks once, for its catalog.
  describe(): Stream {
    return new Stream(this);
  }

  async *read(scan: MessagesScan): AsyncGenerator<Record<string, unknown>> {
    const { selection } = scan;
    for (const row of this.rows(scan.database)) {
      if (selection !== null && !this.accepts(row, selection)) continue;
      for (const record of await this.records(row))
        yield* validateRecords(this, [record], 'Messages');
    }
  }

  // The file a record carries, for streams that support file reads; home is
  // the folder that a '~/' path in chat.db is relative to.
  file(_record: Record<string, unknown>, _home: string): string | null {
    return null;
  }

  protected abstract rows(database: ChatDatabase): Iterable<Row>;

  // Whether an import scope keeps the row.
  protected abstract accepts(row: Row, selection: MessageSelection): boolean;

  protected abstract records(
    row: Row,
  ): Record<string, unknown>[] | Promise<Record<string, unknown>[]>;
}
