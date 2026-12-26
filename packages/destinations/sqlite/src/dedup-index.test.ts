import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  CopyConfiguration,
  Gauge,
  Pipeline,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads: a
// watch finds it changed at its first check and unchanged after.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// A source whose upstream is current whenever it is read.
abstract class LiveSource<
  Context extends AsyncDisposable = AsyncDisposable,
> extends Source<Context> {
  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }
}

// Two records, then a checkpoint on every pass, as a snapshot source saves its
// snapshot even when a pass finds nothing new.
class Checkpointing extends LiveSource {
  readonly identity = 'checkpointing';
  readonly records = new Stream({
    name: 'records',
    jsonSchema: {
      description: 'One records record.',
      type: 'object',
      properties: { id: { description: 'Id of the record.', type: 'integer' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  protected readonly catalog = new Catalog([this.records]);

  override coverage() {
    return { description: 'Two records, read once.', selection: {} };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
  ): AsyncGenerator<SourceMessage> {
    if (state === null)
      for (const id of [1, 2])
        yield { stream: configuration.stream.name, data: { id } };
    yield { type: 'STATE', stream: configuration.stream.name, state: 2 };
  }
}

test('a deduplicating load that finds nothing new leaves the database schema as it was', async () => {
  await using scratch = await new TemporaryFiles().directory('dedup-index-');
  const source = new Checkpointing();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'checkpointing',
        source,
        destination,
        steps: [
          new Copy(source.records, destination.table('records'), {
            id: 'records',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    history,
    admission: new SemaphoreSlim(1),
  });
  const schemaVersion = () => {
    using data = open(destination.path, { readOnly: true });
    return data.prepare('PRAGMA schema_version').get()?.schema_version;
  };
  await pipeline.run();
  const before = schemaVersion();

  const [result] = await pipeline.run();

  assert.equal(result?.count, 0);
  assert.equal(schemaVersion(), before);
});

test('an overwrite_dedup stage that commits again after the commit that replaced its rows merges on the key', async () => {
  await using scratch = await new TemporaryFiles().directory('dedup-index-');
  const stream = new Stream({
    name: 'records',
    jsonSchema: {
      description: 'One records record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'integer' },
        body: { description: 'Body of the record.', type: 'string' },
      },
      required: ['id', 'body'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  await using load = await destination.load({
    clock: globalThis,
    connection: 'records',
  });
  await using stage = await load.prepare(
    new CopyConfiguration(stream, {
      syncMode: 'full_refresh',
      destinationSyncMode: 'overwrite_dedup',
      dedupPolicy: 'replace',
    }),
    destination.table('records'),
    {
      writer: 'records',
      reloading: false,
    },
  );

  await stage.apply({ type: 'RECORD', data: { id: 1, body: 'first' } });
  await stage.commit();
  await stage.apply({ type: 'RECORD', data: { id: 1, body: 'second' } });
  await stage.commit();

  using data = open(destination.path, { readOnly: true });
  assert.deepEqual(
    data
      .prepare('SELECT id, body FROM records')
      .all()
      .map((row) => ({ ...row })),
    [{ id: 1, body: 'second' }],
  );
});

test('an append_dedup copy keyed on a host INTEGER primary key, the alias of the rowid, updates the row of its key on a later load', async () => {
  await using scratch = await new TemporaryFiles().directory('dedup-index-');
  const stream = new Stream({
    name: 'records',
    jsonSchema: {
      description: 'One records record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'integer' },
        body: { description: 'Body of the record.', type: 'string' },
      },
      required: ['id', 'body'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const sync = async (body: string) => {
    await using load = await destination.load({
      clock: globalThis,
      connection: 'records',
    });
    await using stage = await load.prepare(
      new CopyConfiguration(stream, {
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      }),
      destination.table('records', (c) => [
        c.integer('id').primaryKey(),
        c.text('body'),
      ]),
      {
        writer: 'records',
        reloading: false,
      },
    );
    await stage.apply({ type: 'RECORD', data: { id: 1, body } });
    await stage.commit();
  };
  await sync('first');

  await sync('second');

  using data = open(destination.path, { readOnly: true });
  assert.deepEqual(
    data
      .prepare('SELECT id, body FROM records')
      .all()
      .map((row) => ({ ...row })),
    [{ id: 1, body: 'second' }],
  );
});

test('an overwrite_dedup stage keyed on a host INTEGER primary key, the alias of the rowid, merges on the key when it commits again after the commit that replaced its rows', async () => {
  await using scratch = await new TemporaryFiles().directory('dedup-index-');
  const stream = new Stream({
    name: 'records',
    jsonSchema: {
      description: 'One records record.',
      type: 'object',
      properties: {
        id: { description: 'Id of the record.', type: 'integer' },
        body: { description: 'Body of the record.', type: 'string' },
      },
      required: ['id', 'body'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  await using load = await destination.load({
    clock: globalThis,
    connection: 'records',
  });
  await using stage = await load.prepare(
    new CopyConfiguration(stream, {
      syncMode: 'full_refresh',
      destinationSyncMode: 'overwrite_dedup',
      dedupPolicy: 'replace',
    }),
    destination.table('records', (c) => [
      c.integer('id').primaryKey(),
      c.text('body'),
    ]),
    {
      writer: 'records',
      reloading: false,
    },
  );

  await stage.apply({ type: 'RECORD', data: { id: 1, body: 'first' } });
  await stage.commit();
  await stage.apply({ type: 'RECORD', data: { id: 1, body: 'second' } });
  await stage.commit();

  using data = open(destination.path, { readOnly: true });
  assert.deepEqual(
    data
      .prepare('SELECT id, body FROM records')
      .all()
      .map((row) => ({ ...row })),
    [{ id: 1, body: 'second' }],
  );
});

test('an append_dedup copy whose key holds a host INTEGER primary key, the alias of the rowid, beside other columns is refused when it is declared', () => {
  const stream = new Stream({
    name: 'records',
    jsonSchema: {
      description: 'One records record.',
      type: 'object',
      properties: {
        account: { description: 'Account of the record.', type: 'string' },
        id: { description: 'Id of the record.', type: 'integer' },
        body: { description: 'Body of the record.', type: 'string' },
      },
      required: ['account', 'id', 'body'],
    },
    primaryKey: ['account', 'id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  const destination = new SQLiteDestination({ path: 'data.sqlite' });

  const declare = () =>
    destination.validate(
      new CopyConfiguration(stream, {
        syncMode: 'incremental',
        destinationSyncMode: 'append_dedup',
      }),
      destination.table('records', (c) => [
        c.text('account'),
        c.integer('id').primaryKey(),
        c.text('body'),
      ]),
    );

  assert.throws(declare, {
    name: 'TypeError',
    message:
      'Deduplication key (account, id) holds column id, an INTEGER primary key, which SQLite keeps as the rowid: the table holds one row per id, a narrower key than the stream. Key the stream on id alone, or drop the primary key from id.',
  });
});
