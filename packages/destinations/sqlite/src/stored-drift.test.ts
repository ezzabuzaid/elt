import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { SchemaDriftError } from '@zukhruf/schema-drift';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  SQLiteDestination,
  SQLiteSyncHistory,
  readPassStatus,
  warehouse,
} from './index.ts';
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

// Two records behind a cursor, so a run that resumes its checkpoint reads
// none and one that starts over reads both.
class Counting extends LiveSource {
  readonly identity = 'counting';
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
    return {
      description: 'Two records with an increasing cursor.',
      selection: {},
    };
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
    const cursor = typeof state === 'number' ? state : 0;
    for (let id = cursor + 1; id <= 2; id++) {
      yield { stream: configuration.stream.name, data: { id } };
      yield { type: 'STATE', stream: configuration.stream.name, state: id };
    }
  }
}

// An import as the Apple hosts keep one: data.sqlite with its sync history
// and its checkpoints.
function importIn(directory: string) {
  const source = new Counting();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const history = new SQLiteSyncHistory();
  const pipeline = new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name: 'counting',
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
  return {
    path: destination.path,
    // How many records the pass read.
    pass: async () => {
      const [result] = await pipeline.run();
      return result?.count;
    },
  };
}

// The host's apply after an upgrade: the history is progress, so its rows
// stay.
function applyWarehouse(path: string): void {
  using database = open(path);
  warehouse.apply(database, { rows: 'keep' });
}

// How many passes the history of the file at path recorded.
function attempts(path: string): unknown {
  using data = open(path, { readOnly: true });
  return data.prepare('SELECT count(*) AS n FROM _elt_sync_attempts').get()?.n;
}

function edit(path: string, sql: string): void {
  using database = open(path);
  database.exec(sql);
}

test('a sync history view another version made reads as no status, the next pass refuses the file with SchemaDriftError naming the view stale, and after the host applies the warehouse a pass succeeds with the history kept', async () => {
  await using scratch = await new TemporaryFiles().directory('drift-');
  const imported = importIn(scratch.path);
  await imported.pass();
  // An older sync_status, without current_as_of.
  edit(
    imported.path,
    `DROP VIEW sync_status;
    CREATE VIEW sync_status AS SELECT "connector", "status", "started_at", "completed_at", "error", "failure_type", NULL AS "last_successful_sync_at" FROM "_elt_sync_attempts"`,
  );

  const older = readPassStatus(imported.path);
  const refused = await imported.pass().then(
    () => assert.fail('the pass succeeded'),
    (error: unknown) => error,
  );
  const attemptsAfterRefusal = attempts(imported.path);
  applyWarehouse(imported.path);
  await imported.pass();
  const current = readPassStatus(imported.path);

  assert.deepEqual(older, { pass: null, streams: [] });
  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.deepEqual(refused.objects, [
    { name: 'sync_status', kind: 'view', drift: 'stale' },
  ]);
  assert.equal(attemptsAfterRefusal, 1);
  assert.equal(current.pass?.state, 'succeeded');
  assert.equal(attempts(imported.path), 2);
});

test('a sync history table of an older shape makes the next pass refuse the file with SchemaDriftError naming it stale, and the host apply with rows keep rebuilds it and keeps the history', async () => {
  await using scratch = await new TemporaryFiles().directory('drift-');
  const imported = importIn(scratch.path);
  await imported.pass();
  // An older table, without what each source answered.
  edit(
    imported.path,
    `DROP TABLE "_elt_stream_upstreams";
    CREATE TABLE "_elt_stream_upstreams" ("connector" TEXT NOT NULL, "stream" TEXT NOT NULL, PRIMARY KEY ("connector", "stream")) STRICT`,
  );

  const refused = await imported.pass().then(
    () => assert.fail('the pass succeeded'),
    (error: unknown) => error,
  );
  applyWarehouse(imported.path);
  await imported.pass();

  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.deepEqual(refused.objects, [
    { name: '_elt_stream_upstreams', kind: 'table', drift: 'stale' },
  ]);
  assert.equal(readPassStatus(imported.path).pass?.state, 'succeeded');
  using data = open(imported.path, { readOnly: true });
  assert.equal(
    data.prepare('SELECT count(*) AS n FROM sync_attempts').get()?.n,
    2,
  );
});
