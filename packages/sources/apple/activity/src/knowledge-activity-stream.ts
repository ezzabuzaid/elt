import { Retention } from '@zukhruf/snapshot-differential';

import {
  type CopyConfiguration,
  type PartitionStates,
  type Properties,
  type RecordDraft,
  type SchemaRecord,
  type SourceMessage,
  Stream,
  type SyncMode,
  diffSnapshot,
  validateRecords,
} from '@eltjs/elt';
import type {
  KnowledgeEvent,
  KnowledgeStream,
} from '@eltjs/sdk-apple-knowledge';

import type { ActivityScan } from './activity-scan.ts';
import { activityFields, isoTime, retainedSince } from './activity-values.ts';

export const knowledgeEvent = {
  id: {
    ...activityFields.text,
    minLength: 1,
    description: 'knowledgeC event identifier (ZOBJECT.ZUUID).',
  },
  startedAt: {
    ...activityFields.timestamp,
    description:
      'When the event started. macOS drops events once they pass the stream’s maximum age; the row stays loaded.',
  },
  endedAt: {
    ...activityFields.timestamp,
    description: 'When the event ended.',
  },
  createdAt: {
    ...activityFields.timestamp,
    description: 'When knowledgeC stored the event.',
  },
  utcOffsetSeconds: {
    ...activityFields.integer,
    description: 'The device’s offset from UTC when the event happened.',
  },
} as const;

// The fields every knowledgeC row carries, as knowledgeEvent names them.
export const knowledgeEventRecord = (event: KnowledgeEvent) => ({
  id: event.id,
  startedAt: isoTime(event.startedAt),
  endedAt: isoTime(event.endedAt),
  createdAt: isoTime(event.createdAt),
  utcOffsetSeconds: event.utcOffsetSeconds,
});

// An Activity stream over one knowledgeC stream: its description, and how one
// event becomes a row.
export abstract class KnowledgeActivityStream<P extends Properties, E> {
  readonly store = 'knowledge';
  abstract readonly name: string;
  abstract readonly knowledge: KnowledgeStream<E>;
  abstract readonly jsonSchema: {
    readonly type: 'object';
    readonly description: string;
    readonly properties: P;
    readonly required: string[];
  };
  readonly primaryKey: readonly string[] = Object.freeze(['id']);
  readonly supportedSyncModes: readonly SyncMode[] = Object.freeze([
    'full_refresh',
    'incremental',
  ]);
  readonly sourceDefinedCursor = true;
  readonly emitsDeletes = true;
  readonly expiresBy = 'startedAt';
  get retentionDays(): number {
    return this.knowledge.maximumAgeDays;
  }

  // A new Stream each call: the source asks once, for its catalog.
  describe(): Stream {
    return new Stream(this);
  }

  async *messages(
    configuration: CopyConfiguration,
    _state: unknown,
    scan: ActivityScan,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const records = this.#read(scan);
    yield* diffSnapshot(configuration, records, states, {
      policy: new Retention(retainedSince(scan.startedAt, this.retentionDays)),
      signal,
    });
  }

  // One record at a time, so a pass never holds a whole stream's events.
  *#read(scan: ActivityScan): Generator<SchemaRecord<P>> {
    for (const event of scan.knowledge.events(this.knowledge))
      yield* validateRecords(this, [this.record(event)], 'Activity');
  }

  protected abstract record(event: KnowledgeEvent & E): RecordDraft<P>;
}
