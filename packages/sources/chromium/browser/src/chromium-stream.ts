import { type DeletionPolicy, Retention } from '@zukhruf/snapshot-differential';

import {
  type CopyConfiguration,
  type PartitionStates,
  type Properties,
  type RecordDraft,
  type SourceMessage,
  Stream,
  diffGroupedSnapshot,
  diffSnapshot,
  resumeGroupedSnapshot,
  validateRecords,
} from '@eltjs/elt';

import type {
  ChromiumScan,
  ChromiumStore,
  HistoryRange,
  Profiled,
} from './chromium-scan.ts';

export const chromiumFields = {
  profileId: {
    type: 'string',
    minLength: 1,
    description:
      'The folder of the profile, such as Default or Profile 1; refers to profiles.id within this source.',
  },
  text: { type: 'string' },
  nullableText: { type: ['string', 'null'] },
  integer: { type: 'integer' },
  nullableInteger: { type: ['integer', 'null'] },
  ordinal: { type: 'integer', minimum: 0 },
  boolean: { type: 'boolean' },
  // Chromium keeps times to the microsecond.
  instant: { type: ['string', 'null'], format: 'date-time', precision: 6 },
} as const;

const expiresAt = {
  type: 'string',
  format: 'date-time',
  description:
    'When the browser removes this record by age, as Chromium does: a visit 90 days after it happened, the visit of a frame that loaded on its own 3 days sooner, and a URL and its search terms with their last visit, 87 days after it at the soonest. A record that has no time is past it.',
} as const;

// A stream of one profile store: its description, and how a row of a run's
// scan becomes a record. Incremental copies diff snapshots. A stream that the
// browser expires, for a browser that removes old history, has expiresAt and
// keeps a record that vanished past it.
export abstract class ChromiumStream<P extends Properties, Row> {
  abstract readonly name: string;
  abstract readonly store: ChromiumStore;
  abstract readonly description: string;
  abstract readonly properties: P;
  abstract readonly primaryKey: readonly string[];
  // When the browser removes a row by age; none for a store the browser
  // keeps whole.
  readonly #expiry: ((row: Row) => string | null) | undefined;

  constructor(expiry?: (row: Row) => string | null) {
    this.#expiry = expiry;
  }

  // A new Stream each call: the source asks once, for its catalog.
  describe(): Stream {
    const expires = this.#expiry !== undefined;
    const properties = expires
      ? { ...this.properties, expiresAt }
      : this.properties;
    return new Stream({
      name: this.name,
      jsonSchema: {
        type: 'object',
        description: this.description,
        properties,
        required: Object.keys(properties),
      },
      primaryKey: this.primaryKey,
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      ...(expires ? { expiresBy: 'expiresAt' } : { listsEveryRow: true }),
    });
  }

  abstract messages(
    configuration: CopyConfiguration,
    scan: ChromiumScan,
    states: PartitionStates,
    signal: AbortSignal | undefined,
  ): AsyncGenerator<SourceMessage>;

  // One record at a time, so a pass never holds a whole store's rows.
  protected *records(
    stream: Stream,
    rows: Iterable<Row>,
  ): Generator<Record<string, unknown>> {
    const expiry = this.#expiry;
    for (const row of rows) {
      const draft = this.record(row);
      yield* validateRecords(
        stream,
        [expiry === undefined ? draft : { ...draft, expiresAt: expiry(row) }],
        'Chromium',
      );
    }
  }

  // The browser removed what expired before the scan began. A store the
  // browser keeps whole declares listsEveryRow and takes no policy.
  protected policy(scan: ChromiumScan): DeletionPolicy | undefined {
    return this.#expiry === undefined
      ? undefined
      : new Retention(scan.startedAt);
  }

  protected abstract record(row: Row): RecordDraft<P>;
}

// What the source needs from any stream, whatever its record type.
export type ChromiumReader = Pick<
  ChromiumStream<Properties, unknown>,
  'name' | 'store' | 'describe' | 'messages'
>;

// A stream whose rows each pass reads whole from its store, and diffs record
// by record.
export abstract class WholeStoreStream<
  P extends Properties,
  Row,
> extends ChromiumStream<P, Row> {
  messages(
    configuration: CopyConfiguration,
    scan: ChromiumScan,
    states: PartitionStates,
    signal: AbortSignal | undefined,
  ): AsyncGenerator<SourceMessage> {
    return diffSnapshot(
      configuration,
      this.records(configuration.stream, this.rows(scan)),
      states,
      { policy: this.policy(scan), signal },
    );
  }

  protected abstract rows(scan: ChromiumScan): Iterable<Row>;
}

// Bumped whenever record() or a range stream's fields change, so that every
// range is read again.
const recordVersion = 1;

// A History stream whose table each pass reads by id range: only a range whose
// digest changed is read again, validated and diffed, as pt-table-checksum
// compares a table chunk by chunk. A key that no range holds any more is
// judged by the policy. See ADR 0003.
export abstract class IdRangeStream<
  P extends Properties,
  Row,
> extends ChromiumStream<P, Profiled<Row>> {
  async *messages(
    configuration: CopyConfiguration,
    scan: ChromiumScan,
    states: PartitionStates,
    signal: AbortSignal | undefined,
  ): AsyncGenerator<SourceMessage> {
    const groups = this.ranges(scan).map((range) => ({
      key: `${range.profileId}/${range.first}`,
      fingerprint: `${recordVersion}:${range.digest}`,
      records: () => this.records(configuration.stream, range.rows()),
    }));
    await using snapshot = await resumeGroupedSnapshot(configuration, states);
    yield* diffGroupedSnapshot(configuration, groups, snapshot, {
      policy: this.policy(scan),
      signal,
    });
  }

  protected abstract ranges(
    scan: ChromiumScan,
  ): IteratorObject<HistoryRange<Row>, undefined>;
}
