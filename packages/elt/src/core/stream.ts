import { Deduplication } from './deduplication.ts';
import { FileReference } from './file-read.ts';
import { type StreamSchema, keepChecked } from './record-validation.ts';
import { declaredFields } from './shapes/declared-shape.ts';

export type SyncMode = 'full_refresh' | 'incremental';

// The types say true, yet a source written in JavaScript can declare any value.
function requireTrue(name: string, declared: unknown): void {
  if (declared !== undefined && declared !== true)
    throw new TypeError(`${name} must be true when declared`);
}

// A source's immutable description of a resource, without extraction behavior.
export class Stream {
  readonly name: string;
  readonly jsonSchema: StreamSchema;
  readonly primaryKey: readonly string[];
  readonly supportedSyncModes: readonly SyncMode[];
  readonly supportsFileTransfer?: true;
  // Incremental progress is opaque source state, so copies select no cursorField.
  readonly sourceDefinedCursor?: true;
  // The field that a copy compares when it selects no cursorField, as
  // Airbyte's default_cursor_field: a path of one top-level property.
  readonly defaultCursorField?: readonly [string];
  // Incremental reads may emit DELETE messages keyed by primaryKey.
  readonly emitsDeletes?: true;
  // The source reads the stream once per value of these primaryKey fields and
  // keeps each partition's state apart; every record carries its partition.
  readonly partitionKey?: readonly string[];
  // The upstream drops records once this timestamp field passes its retention,
  // without a deletion: a record that vanished before the read's horizon
  // expired, and its row stays loaded.
  readonly expiresBy?: string;
  // Every read lists every row the upstream holds, or of a partitioned
  // stream every row of each partition it reads, so diffSnapshot deletes a
  // key the read does not list (ClosedWorld). The upstream then holds every
  // row the copy keeps, and a destination can load the stream again from it
  // (ADR 0052).
  readonly listsEveryRow?: true;

  constructor({
    name,
    jsonSchema,
    primaryKey = [],
    supportedSyncModes,
    supportsFileTransfer,
    sourceDefinedCursor,
    defaultCursorField,
    emitsDeletes,
    partitionKey,
    expiresBy,
    listsEveryRow,
  }: {
    name: string;
    jsonSchema: StreamSchema;
    primaryKey?: readonly string[];
    supportedSyncModes: readonly SyncMode[];
    supportsFileTransfer?: true;
    sourceDefinedCursor?: true;
    defaultCursorField?: readonly [string];
    emitsDeletes?: true;
    partitionKey?: readonly string[];
    expiresBy?: string;
    listsEveryRow?: true;
  }) {
    if (!name || name.includes('\0'))
      throw new TypeError('Invalid stream name');
    const modes: unknown = supportedSyncModes;
    if (
      !Array.isArray(modes) ||
      supportedSyncModes.length === 0 ||
      !modes.every(
        (mode: unknown) => mode === 'full_refresh' || mode === 'incremental',
      ) ||
      new Set(supportedSyncModes).size !== supportedSyncModes.length
    )
      throw new TypeError('A stream requires distinct supported sync modes');
    this.name = name;
    requireTrue('supportsFileTransfer', supportsFileTransfer);
    this.supportsFileTransfer = supportsFileTransfer;
    requireTrue('sourceDefinedCursor', sourceDefinedCursor);
    requireTrue('emitsDeletes', emitsDeletes);
    if (
      (sourceDefinedCursor || emitsDeletes) &&
      !supportedSyncModes.includes('incremental')
    )
      throw new TypeError(
        'A source-defined cursor or deletions require incremental support',
      );
    if (emitsDeletes && primaryKey.length === 0)
      throw new TypeError(
        'A stream that emits deletions requires a primaryKey',
      );
    this.sourceDefinedCursor = sourceDefinedCursor;
    if (defaultCursorField !== undefined) {
      // A source-defined cursor has no field for a copy to compare.
      if (sourceDefinedCursor)
        throw new TypeError(
          'A stream with sourceDefinedCursor has no defaultCursorField',
        );
      this.defaultCursorField = Object.freeze([...defaultCursorField]);
    }
    this.emitsDeletes = emitsDeletes;
    // A schema that no destination can store fails here, before any read. The
    // check comes first, since a schema nested too deep overflows the clone.
    const declared = declaredFields(jsonSchema, `Stream ${name}`);
    this.jsonSchema = structuredClone(jsonSchema);
    // Snapshot nested metadata too, so changes in a source cannot rewrite a pipeline.
    const seen = new WeakSet<object>();
    const freeze = (value: unknown): void => {
      if (value === null || typeof value !== 'object' || seen.has(value))
        return;
      seen.add(value);
      for (const child of Object.values(value)) freeze(child);
      Object.freeze(value);
    };
    freeze(this.jsonSchema);
    keepChecked(this.jsonSchema, declared);
    this.primaryKey = Object.freeze([...primaryKey]);
    this.supportedSyncModes = Object.freeze([...supportedSyncModes]);
    if (partitionKey !== undefined) {
      const fields: unknown = partitionKey;
      if (
        !Array.isArray(fields) ||
        partitionKey.length === 0 ||
        new Set(partitionKey).size !== partitionKey.length ||
        !partitionKey.every((field) => primaryKey.includes(field))
      )
        throw new TypeError(
          'partitionKey fields must be distinct members of primaryKey',
        );
      this.partitionKey = Object.freeze([...partitionKey]);
      new Deduplication(this, this.partitionKey);
    }
    if (expiresBy !== undefined) {
      const field = jsonSchema.properties?.[expiresBy];
      if (
        !emitsDeletes ||
        field?.type !== 'string' ||
        field.format !== 'date-time'
      )
        throw new TypeError(
          'expiresBy must name a non-null date-time property of a stream that emits deletions',
        );
      // Snapshots compare expiry with a millisecond horizon as text.
      if (field.precision !== undefined && field.precision !== 3)
        throw new TypeError(
          `expiresBy ${expiresBy} must keep milliseconds; it declares precision ${field.precision}`,
        );
      this.expiresBy = expiresBy;
    }
    if (listsEveryRow !== undefined) {
      requireTrue('listsEveryRow', listsEveryRow);
      // A scan deletes the keys it does not list, and an expiring upstream
      // drops rows the copy keeps.
      if (!emitsDeletes || expiresBy !== undefined)
        throw new TypeError(
          'A stream that lists every row emits deletions and does not expire',
        );
      this.listsEveryRow = listsEveryRow;
    }
    Object.freeze(this);
  }
  get file(): FileReference {
    if (this.supportsFileTransfer !== true)
      throw new TypeError(
        `Stream ${this.name} does not support file extraction`,
      );
    return new FileReference(this);
  }
}
