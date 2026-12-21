import {
  type FieldSchema,
  Stream,
  type SyncMode,
  validateRecords,
} from '@eltjs/elt';
import type { AddressBookStore } from '@eltjs/sdk-apple-contacts';

import type { ContactSelection, ContactsScan } from './contacts-scan.ts';

// What the source needs from any Contacts stream, whatever its rows.
export type ContactsReader = {
  readonly name: string;
  describe(): Stream;
  read(scan: ContactsScan): AsyncIterable<Record<string, unknown>>;
};

// A Contacts stream: its description, and how its records come out of every
// account store. Reading is the same for every stream: each store's rows the
// container selection keeps, each projected into records that name their
// store and whose fields follow the schema's order, then validated, so
// streams supply only those steps. A row's key is an identity its store
// enforces, a Z_PK or a join table's primary key, with the store.
export abstract class AppleContactsStream<Row> {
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

  // One row at a time, so a pass never holds a whole store's rows and an
  // image's bytes are hashed one file after another.
  async *read(scan: ContactsScan): AsyncGenerator<Record<string, unknown>> {
    const fields = Object.keys(this.jsonSchema.properties);
    for (const store of scan.stores) {
      const selection = scan.selection(store);
      for (const row of this.rows(store)) {
        if (selection !== null && !this.accepts(row, selection)) continue;
        const records = (await this.records(row, store, scan)).map((values) => {
          const record: Record<string, unknown> = {
            ...values,
            store: store.identifier,
          };
          return Object.fromEntries(
            fields.map((field) => [field, record[field] ?? null]),
          );
        });
        yield* validateRecords(this, records, 'Contacts');
      }
    }
  }

  protected abstract rows(store: AddressBookStore): Iterable<Row>;

  // Whether a container selection keeps the row.
  protected abstract accepts(row: Row, selection: ContactSelection): boolean;

  // A row's fields by name; read() orders them as the schema lists them.
  protected abstract records(
    row: Row,
    store: AddressBookStore,
    scan: ContactsScan,
  ): Record<string, unknown>[] | Promise<Record<string, unknown>[]>;
}
