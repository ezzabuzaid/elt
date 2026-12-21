import {
  type Properties,
  type RecordDraft,
  type SchemaRecord,
  Stream,
  type SyncMode,
  validateRecords,
} from '@eltjs/elt';
import { eventKitFields } from '@eltjs/source-apple-macos/eventkit-fields';

import type { CallHistoryScan } from './call-history-scan.ts';

export const callHistoryFields = {
  ...eventKitFields,
  nullableId: { type: ['string', 'null'], minLength: 1 },
  nullableBoolean: { type: ['boolean', 'null'] },
  nullableInteger: { type: ['integer', 'null'] },
  nullableSeconds: { type: ['number', 'null'], minimum: 0 },
  nullableInstant: {
    type: ['string', 'null'],
    format: 'date-time',
    precision: 6,
  },
} as const;

// What the source needs from any Call History stream, whatever its record
// type.
export type CallHistoryReader = {
  readonly name: string;
  describe(): Stream;
  read(scan: CallHistoryScan): Iterable<Record<string, unknown>>;
};

// A Call History stream: its description, and how its records come out of a
// run's scan. Reading is the same for every stream — pick the rows, project
// each, validate against the schema — so streams supply only those two steps.
export abstract class AppleCallHistoryStream<P extends Properties, Row> {
  abstract readonly name: string;
  abstract readonly jsonSchema: {
    readonly type: 'object';
    readonly description: string;
    readonly properties: P;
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

  // One row at a time, so a pass never holds a whole store's rows.
  *read(scan: CallHistoryScan): Generator<SchemaRecord<P>> {
    for (const row of this.rows(scan))
      yield* validateRecords(this, this.records(row), 'Call History');
  }

  protected abstract rows(scan: CallHistoryScan): Iterable<Row>;

  protected abstract records(row: Row): RecordDraft<P>[];
}
