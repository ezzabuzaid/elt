import assert from 'node:assert/strict';
import { test } from 'node:test';

import { CheckpointStore, ConsumerGroup } from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { Retention } from '@zukhruf/snapshot-differential';
import { open } from '@zukhruf/sqlite-open';

import {
  CopyConfiguration,
  IterableSource,
  Stream,
  diffSnapshot,
} from './index.ts';

const jsonSchema = {
  type: 'object',
  description: 'A task.',
  properties: {
    name: { type: 'string', description: 'Name of the task.' },
    expiresAt: {
      type: 'string',
      format: 'date-time',
      description: 'When the host drops the task.',
    },
  },
  required: ['name', 'expiresAt'],
} as const;

async function claimed(stream: string) {
  const group = new ConsumerGroup(
    'test',
    new CheckpointStore(new SqliteDatabase(open(':memory:'))),
  );
  return group.claim(
    { stream, partition: '0' },
    { version: 1, encode: () => null, decode: () => null },
  );
}

function incremental(stream: Stream): CopyConfiguration {
  return new CopyConfiguration(stream, {
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
  });
}

test('a closed-world snapshot stream gives the configuration a destination receives listsEveryRow, and a stream without deletions does not', () => {
  const source = new IterableSource({
    identity: 'tasks',
    streams: {
      listed: {
        description: 'Each task that the host holds now.',
        jsonSchema,
        primaryKey: ['name'],
        deletions: 'closed-world',
        snapshot: () => [],
      },
      kept: {
        description: 'Each task that the host held.',
        jsonSchema,
        primaryKey: ['name'],
        snapshot: () => [],
      },
    },
  });

  const listed = incremental(source.streams.listed);
  const kept = incremental(source.streams.kept);

  assert.equal(listed.stream.listsEveryRow, true);
  assert.equal(listed.stream.emitsDeletes, true);
  assert.equal(kept.stream.listsEveryRow, undefined);
});

test('a stream refuses listsEveryRow without emitsDeletes', () => {
  assert.throws(
    () =>
      new Stream({
        name: 'tasks',
        jsonSchema,
        primaryKey: ['name'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        sourceDefinedCursor: true,
        listsEveryRow: true,
      }),
    {
      name: 'TypeError',
      message:
        'A stream that lists every row emits deletions and does not expire',
    },
  );
});

test('a stream refuses listsEveryRow with expiresBy', () => {
  assert.throws(
    () =>
      new Stream({
        name: 'tasks',
        jsonSchema,
        primaryKey: ['name'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
        expiresBy: 'expiresAt',
        listsEveryRow: true,
      }),
    {
      name: 'TypeError',
      message:
        'A stream that lists every row emits deletions and does not expire',
    },
  );
});

test('the snapshot diff of a stream that lists every row deletes each key a sync no longer lists, with no policy from the source', async () => {
  const stream = new Stream({
    name: 'tasks',
    jsonSchema,
    primaryKey: ['name'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    listsEveryRow: true,
  });
  const states = await claimed('tasks');
  const expiresAt = '2026-12-22T00:00:00.000Z';
  const configuration = incremental(stream);
  await Array.fromAsync(
    diffSnapshot(
      configuration,
      [
        { name: 'a', expiresAt },
        { name: 'b', expiresAt },
      ],
      states,
      { signal: undefined },
    ),
  );

  const messages = await Array.fromAsync(
    diffSnapshot(configuration, [{ name: 'a', expiresAt }], states, {
      signal: undefined,
    }),
  );

  assert.deepEqual(
    messages.filter((message) => 'type' in message && message.type !== 'STATE'),
    [{ type: 'DELETE', stream: 'tasks', key: { name: 'b' } }],
  );
});

test('the snapshot diff of a stream that lists every row refuses a policy from the source', async () => {
  const stream = new Stream({
    name: 'tasks',
    jsonSchema,
    primaryKey: ['name'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    listsEveryRow: true,
  });
  const states = await claimed('tasks');

  await assert.rejects(
    Array.fromAsync(
      diffSnapshot(incremental(stream), [], states, {
        policy: new Retention('2026-12-22T00:00:00.000Z'),
        signal: undefined,
      }),
    ),
    {
      name: 'TypeError',
      message:
        'Stream tasks declares listsEveryRow, so its snapshot diff takes no policy',
    },
  );
});

test('the snapshot diff of a stream that lists every row refuses a window of rereads', async () => {
  const stream = new Stream({
    name: 'tasks',
    jsonSchema,
    primaryKey: ['name'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
    listsEveryRow: true,
  });
  const states = await claimed('tasks');

  await assert.rejects(
    Array.fromAsync(
      diffSnapshot(incremental(stream), [], states, {
        rereads: () => true,
        signal: undefined,
      }),
    ),
    {
      name: 'TypeError',
      message:
        'Stream tasks declares listsEveryRow, so each scan lists every row and rereads no window',
    },
  );
});
