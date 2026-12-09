import assert from 'node:assert/strict';
import { chmodSync } from 'node:fs';
import { join } from 'node:path';
import { test } from 'node:test';

import { createClock } from '@sinonjs/fake-timers';
import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  DerivedDatasetError,
  DerivedDatasetsError,
  type FailureType,
  Gauge,
  Pipeline,
  PipelineError,
  type RecordedPass,
  Source,
  Stream,
  SyncHistory,
} from '@eltjs/elt';

import {
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
  installSQLiteCatalog,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads: a
// watch finds it changed at its first check and unchanged after.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// Records with ids, loaded into raw_records and read through records; it
// fails every read while failing is set.
class Records extends Source {
  readonly identity: string = 'records';
  failing = false;
  readonly records = new Stream({
    name: 'records',
    jsonSchema: {
      type: 'object',
      description: 'A record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.records]);
  readonly ids: readonly string[];

  constructor(ids: readonly string[]) {
    super();
    this.ids = ids;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    if (this.failing) throw new Error('the store is gone');
    for (const id of this.ids)
      yield { stream: configuration.stream.name, data: { id } };
  }
}

function recordsPipeline(path: string, source: Records, sql: string) {
  const destination = withWarehouse(new SQLiteDestination({ path }));
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    derived: [
      new View({
        into: destination,
        name: 'record_count',
        description: 'How many records loaded.',
        columns: { n: 'Number of records.' },
        sql,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// The sqlite3 shell agents read with. For no rows, sqlite3 -json prints
// nothing, not [].
async function shell(database: string, sql: string, signal: AbortSignal) {
  const { stdout, stderr } = await new Command(
    '/usr/bin/sqlite3',
    ['-readonly', '-json', database, sql],
    { env: process.env, clock: globalThis },
  ).run({ signal });
  return { rows: stdout === '' ? [] : JSON.parse(stdout), stderr };
}

const views = (path: string) => {
  using database = open(path, { readOnly: true });
  return database
    .prepare("SELECT name FROM sqlite_schema WHERE type = 'view' ORDER BY name")
    .all()
    .map(({ name }) => String(name));
};

const schemaVersion = (path: string) => {
  using database = open(path, { readOnly: true });
  return database.prepare('PRAGMA schema_version').get()?.schema_version;
};

test('a view a pipeline declares appears once the tables it reads have loaded, with its columns in the catalog, and a run that changes nothing leaves it as it was', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const pipeline = recordsPipeline(
    path,
    new Records(['r1', 'r2']),
    'SELECT count(*) AS n FROM records',
  );

  await pipeline.run();
  const version = schemaVersion(path);
  await pipeline.run();

  assert.deepEqual(
    (await shell(path, 'SELECT n FROM record_count', t.signal)).rows,
    [{ n: 2 }],
  );
  assert.deepEqual(
    (
      await shell(
        path,
        "SELECT kind, name, description FROM catalog WHERE name LIKE 'record_count%' ORDER BY name",
        t.signal,
      )
    ).rows,
    [
      {
        kind: 'view',
        name: 'record_count',
        description: 'How many records loaded.',
      },
      {
        kind: 'column',
        name: 'record_count.n',
        description: 'Number of records.',
      },
    ],
  );
  assert.equal(schemaVersion(path), version);
});

// A sync history that a host keeps in a different store, so that the load
// is the last connection that writes the SQLite file in a pass. No host has
// one, but nothing in the destination prevents it.
class ElsewhereHistory extends SyncHistory<SQLiteTable> {
  protected override async recordChecks(): Promise<void> {}

  override async install(): Promise<void> {}

  // It records nothing, so it raises no error.
  override failureType(): FailureType {
    return 'config';
  }

  override async begin(): Promise<RecordedPass<SQLiteTable>> {
    return {
      finish: async () => {},
      fail: async () => {},
      [Symbol.asyncDispose]: async () => {},
    };
  }
}

test(
  'a reader that cannot write the folder reads the file after each writer of it closed last: the load, the catalog, the sync history and a view',
  {
    skip:
      process.platform === 'win32' || process.getuid?.() === 0
        ? 'the folder mode must deny writes to this process'
        : false,
  },
  async () => {
    await using scratch = await new TemporaryFiles().directory('elt-view-');
    const path = join(scratch.path, 'data.sqlite');
    const source = new Records(['r1', 'r2']);
    const destination = withWarehouse(new SQLiteDestination({ path }));
    const connection = new Connection({
      name: 'records',
      source,
      destination,
      steps: [new Copy(source.records, destination.table('records'))],
    });
    // What a reader in a sandbox reads, with the folder closed to writes.
    const read = (sql: string) => {
      chmodSync(scratch.path, 0o555);
      try {
        using database = open(path, { readOnly: true });
        return { ...database.prepare(sql).get() };
      } finally {
        chmodSync(scratch.path, 0o755);
      }
    };

    await new Pipeline({
      clock: globalThis,
      connections: [connection],
      history: new ElsewhereHistory(),
      admission: new SemaphoreSlim(1),
    }).run();
    const afterLoad = read('SELECT count(*) AS n FROM records');
    installSQLiteCatalog({ path });
    const afterCatalog = read('SELECT count(*) AS n FROM catalog');
    await new Pipeline({
      clock: globalThis,
      connections: [connection],
      history: new SQLiteSyncHistory(),
      admission: new SemaphoreSlim(1),
    }).run();
    const afterHistory = read('SELECT status FROM sync_status');
    await recordsPipeline(
      path,
      source,
      'SELECT count(*) AS n FROM records',
    ).run();
    const afterView = read('SELECT n FROM record_count');

    assert.deepEqual(afterLoad, { n: 2 });
    assert.ok(Number(afterCatalog.n) > 0);
    assert.deepEqual(afterHistory, { status: 'succeeded' });
    assert.deepEqual(afterView, { n: 2 });
  },
);

test('a view that reads a table no copy of the pipeline makes fails the run with the error of SQLite, after the copies loaded', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const pipeline = recordsPipeline(
    path,
    new Records(['r1']),
    'SELECT count(*) AS n FROM recordz',
  );

  const error = await pipeline.run().then(
    () => assert.fail('the run reported nothing'),
    (error: unknown) => error,
  );

  assert.ok(!(error instanceof PipelineError), String(error));
  assert.ok(Error.isError(error));
  assert.match(error.message, /no such table: (main\.)?recordz/);
  assert.deepEqual(
    (await shell(path, 'SELECT id FROM records', t.signal)).rows,
    [{ id: 'r1' }],
  );
  assert.equal(views(path).includes('record_count'), false);
});

test('a view whose input has not loaded yet stays absent, and appears with the run that loads it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const source = new Records(['r1']);
  const pipeline = recordsPipeline(
    path,
    source,
    'SELECT count(*) AS n FROM records',
  );
  source.failing = true;

  const failed = await pipeline.run().then(
    () => assert.fail('the copy reported no failure'),
    (error: unknown) => error,
  );
  const before = views(path);
  source.failing = false;
  await pipeline.run();

  assert.ok(failed instanceof PipelineError);
  assert.equal(before.includes('record_count'), false);
  assert.deepEqual(
    (await shell(path, 'SELECT n FROM record_count', t.signal)).rows,
    [{ n: 1 }],
  );
});

test('derived_status says that a view waits while its input has not loaded, that it is current once it appears, and that it failed, with the error of SQLite, when its SQL does not compile', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const source = new Records(['r1']);
  const status = `SELECT dataset, kind, state, error IS NOT NULL AS failing FROM derived_status ORDER BY dataset`;
  source.failing = true;
  await assert.rejects(
    recordsPipeline(path, source, 'SELECT count(*) AS n FROM records').run(),
    PipelineError,
  );
  const waiting = (await shell(path, status, t.signal)).rows;
  source.failing = false;
  await recordsPipeline(
    path,
    source,
    'SELECT count(*) AS n FROM records',
  ).run();
  const current = (await shell(path, status, t.signal)).rows;

  await assert.rejects(
    recordsPipeline(path, source, 'SELECT count(*) AS n FROM recordz').run(),
    DerivedDatasetError,
  );

  assert.deepEqual(
    { waiting, current, failed: (await shell(path, status, t.signal)).rows },
    {
      waiting: [
        { dataset: 'record_count', kind: 'view', state: 'waiting', failing: 0 },
      ],
      current: [
        { dataset: 'record_count', kind: 'view', state: 'current', failing: 0 },
      ],
      failed: [
        { dataset: 'record_count', kind: 'view', state: 'failed', failing: 1 },
      ],
    },
  );
});

test('a run refreshes the views beside two views that SQLite refuses, and then rejects with both dataset failures, in declared order', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const source = new Records(['r1', 'r2']);
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const view = (name: string, sql: string) =>
    new View({
      into: destination,
      name,
      description: `The view ${name}.`,
      columns: { n: 'A number.' },
      sql,
    });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    derived: [
      view('before_count', 'SELECT count(*) AS n FROM records'),
      view('broken', 'SELECT count(*) AS n FROM recordz'),
      view('between_count', 'SELECT count(*) AS n FROM records'),
      view('also_broken', 'SELECT count(*) AS n FROM extras'),
      view('after_count', 'SELECT count(*) AS n FROM records'),
    ],
    admission: new SemaphoreSlim(1),
  });

  const error = await pipeline.run().then(
    () => assert.fail('the run reported nothing'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof DerivedDatasetsError, String(error));
  assert.deepEqual(
    {
      failures: error.errors.map(({ dataset, message, cause }) => ({
        dataset,
        message,
        cause: Error.isError(cause) ? cause.message : cause,
      })),
      first: error.cause === error.errors[0],
      status: (
        await shell(
          path,
          'SELECT dataset, state, error FROM derived_status ORDER BY dataset',
          t.signal,
        )
      ).rows,
      counts: (
        await shell(
          path,
          'SELECT (SELECT n FROM before_count) AS first, (SELECT n FROM between_count) AS middle, (SELECT n FROM after_count) AS last',
          t.signal,
        )
      ).rows,
    },
    {
      failures: [
        {
          dataset: 'broken',
          message: 'Derived dataset broken failed: no such table: recordz',
          cause: 'no such table: recordz',
        },
        {
          dataset: 'also_broken',
          message: 'Derived dataset also_broken failed: no such table: extras',
          cause: 'no such table: extras',
        },
      ],
      first: true,
      status: [
        { dataset: 'after_count', state: 'current', error: null },
        {
          dataset: 'also_broken',
          state: 'failed',
          error: 'no such table: extras',
        },
        { dataset: 'before_count', state: 'current', error: null },
        { dataset: 'between_count', state: 'current', error: null },
        {
          dataset: 'broken',
          state: 'failed',
          error: 'no such table: recordz',
        },
      ],
      counts: [{ first: 2, middle: 2, last: 2 }],
    },
  );
});

test('a view that reads a view still waiting for its copy waits too, and both appear with the run that loads the copy', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const source = new Records(['r1', 'r2']);
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    derived: [
      new View({
        into: destination,
        name: 'record_count',
        description: 'How many records loaded.',
        columns: { n: 'Number of records.' },
        sql: 'SELECT count(*) AS n FROM raw_records',
      }),
      new View({
        into: destination,
        name: 'record_load',
        description: 'Whether more than one record loaded.',
        columns: { many: 'Whether more than one record loaded.' },
        sql: 'SELECT n > 1 AS many FROM record_count',
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  source.failing = true;

  const failed = await pipeline.run().then(
    () => assert.fail('the copy reported no failure'),
    (error: unknown) => error,
  );
  const before = views(path);
  source.failing = false;
  await pipeline.run();

  assert.ok(failed instanceof PipelineError, String(failed));
  assert.deepEqual(
    before.filter((name) => name.startsWith('record_')),
    [],
  );
  assert.deepEqual(
    (await shell(path, 'SELECT many FROM record_load', t.signal)).rows,
    [{ many: 1 }],
  );
});

// The records of a second store, which a second connection loads.
class Inputs extends Records {
  override readonly identity = 'inputs';
}

// A pipeline whose connection records loads records, whose connection inputs
// loads dataset_inputs, and whose views are candidates and judgment_inputs,
// which reads candidates.
function judgedPipeline(
  path: string,
  sources: { records: Records; inputs: Inputs },
  candidates: { sql: string; columns: Readonly<Record<string, string>> },
  judged: { sql: string; columns: Readonly<Record<string, string>> },
) {
  const destination = withWarehouse(new SQLiteDestination({ path }));
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source: sources.records,
        destination,
        steps: [
          new Copy(sources.records.records, destination.table('records')),
        ],
      }),
      new Connection({
        name: 'inputs',
        source: sources.inputs,
        destination,
        steps: [
          new Copy(sources.inputs.records, destination.table('dataset_inputs')),
        ],
      }),
    ],
    derived: [
      new View({
        into: destination,
        name: 'candidates',
        description: 'The records to judge.',
        ...candidates,
      }),
      new View({
        into: destination,
        name: 'judgment_inputs',
        description: 'What each judgment reads.',
        ...judged,
      }),
    ],
    admission: new SemaphoreSlim(2),
  });
}

test('a view redeclared over a table its copy has not loaded yet leaves no view of its earlier declaration, so a view that reads it waits too, not fails', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const sources = { records: new Records(['r1']), inputs: new Inputs(['r1']) };
  sources.inputs.failing = true;
  await assert.rejects(
    judgedPipeline(
      path,
      sources,
      { sql: 'SELECT id FROM records', columns: { id: 'Record id.' } },
      { sql: 'SELECT id FROM candidates', columns: { id: 'Record id.' } },
    ).run(),
    PipelineError,
  );
  const ownViews = (names: readonly string[]) =>
    names.filter((name) => name === 'candidates' || name === 'judgment_inputs');
  const before = ownViews(views(path));

  const error = await judgedPipeline(
    path,
    sources,
    {
      sql: 'SELECT r.id, d.id AS input FROM records r JOIN dataset_inputs d USING (id)',
      columns: { id: 'Record id.', input: 'Its input.' },
    },
    { sql: 'SELECT input FROM candidates', columns: { input: 'Its input.' } },
  )
    .run()
    .then(
      () => assert.fail('the run reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    {
      before,
      error: error.errors.map(({ message }: Error) => message),
      after: ownViews(views(path)),
      status: (
        await shell(
          path,
          `SELECT dataset, state FROM derived_status ORDER BY dataset`,
          t.signal,
        )
      ).rows,
      described: (
        await shell(
          path,
          `SELECT DISTINCT name FROM catalog WHERE name IN ('candidates', 'judgment_inputs')`,
          t.signal,
        )
      ).rows,
    },
    {
      before: ['candidates', 'judgment_inputs'],
      error: ['the store is gone'],
      after: [],
      status: [
        { dataset: 'candidates', state: 'waiting' },
        { dataset: 'judgment_inputs', state: 'waiting' },
      ],
      described: [],
    },
  );
});

test('a view that reads a view declared after it is published by the refresh after the passes, once the later view is there', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const source = new Records(['r1', 'r2']);
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    derived: [
      new View({
        into: destination,
        name: 'record_load',
        description: 'Whether more than one record loaded.',
        columns: { many: 'Whether more than one record loaded.' },
        sql: 'SELECT n > 1 AS many FROM record_count',
      }),
      new View({
        into: destination,
        name: 'record_count',
        description: 'How many records loaded.',
        columns: { n: 'Number of records.' },
        sql: 'SELECT count(*) AS n FROM raw_records',
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  // The refresh that the commit of the copy asks for fails record_load,
  // since record_count is not there yet; the refresh after the pass tries it
  // again once record_count is there.
  await pipeline.run();

  assert.deepEqual(
    (await shell(path, 'SELECT many FROM record_load', t.signal)).rows,
    [{ many: 1 }],
  );
});

test('under a watch, a view that reads a view still waiting for its copy waits too, and the later checks of the watch do not reject it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const clock = createClock(0);
  // The pipeline asks for the next check only after it took in the last
  // one, so the third read tells that the second check was taken in.
  const third = Promise.withResolvers<void>();
  let reads = 0;
  class Counted extends Gauge<number> {
    protected async read(): Promise<number> {
      reads += 1;
      if (reads === 3) third.resolve();
      return 0;
    }
  }
  class Checked extends Records {
    override changeSignals(streams: readonly Stream[]) {
      return [{ gauge: new Counted(), streams, interval: 1000, timeout: 1000 }];
    }
  }
  const source = new Checked(['r1']);
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const pipeline = new Pipeline({
    clock,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'records',
        source,
        destination,
        steps: [new Copy(source.records, destination.table('records'))],
      }),
    ],
    derived: [
      new View({
        into: destination,
        name: 'record_count',
        description: 'How many records loaded.',
        columns: { n: 'Number of records.' },
        sql: 'SELECT count(*) AS n FROM raw_records',
      }),
      new View({
        into: destination,
        name: 'record_load',
        description: 'Whether more than one record loaded.',
        columns: { many: 'Whether more than one record loaded.' },
        sql: 'SELECT n > 1 AS many FROM record_count',
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  source.failing = true;
  const controller = new AbortController();

  const watching = pipeline.watch({ signal: controller.signal });
  const pass = await watching.next();
  const later = watching.next();
  // Two later checks, before the first retry of the failed copy is due.
  await clock.tickAsync(2000);
  await Promise.race([third.promise, later]);
  controller.abort();
  const end = await later;

  assert.equal(pass.done, false);
  assert.equal(reads, 3);
  assert.equal(end.done, true);
  assert.deepEqual(
    views(path).filter((name) => name.startsWith('record_')),
    [],
  );
});

test('under a watch, a view appears after the pass that loads its input, without holding the pass back', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-view-');
  const path = join(scratch.path, 'data.sqlite');
  const pipeline = recordsPipeline(
    path,
    new Records(['r1', 'r2']),
    'SELECT count(*) AS n FROM records',
  );
  const controller = new AbortController();

  const watching = pipeline.watch({ signal: controller.signal });
  const pass = await watching.next();
  await waitFor(
    () => {
      assert.ok(
        views(path).includes('record_count'),
        'the view never appeared',
      );
    },
    { signal: t.signal, interval: 10 },
  );
  controller.abort();
  await watching.return(undefined);

  assert.equal(pass.done, false);
  assert.deepEqual(
    (await shell(path, 'SELECT n FROM record_count', t.signal)).rows,
    [{ n: 2 }],
  );
});
