import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { SqliteDeclaration } from '@zukhruf/schema-drift/sqlite';
import { open } from '@zukhruf/sqlite-open';

import {
  Claim,
  Connection,
  Copy,
  type DerivedDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  PipelineError,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDerivedStatus,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
  View,
  readDerivedStatus,
  readPassStatus,
  warehouse,
} from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule of a model that cannot say which one it is while it is unreachable,
// and that refuses each input in failing.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  reachable = true;
  version = 'shout-1';
  readonly failing = new Set<string>();
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = loud;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    if (!this.reachable) throw new Error('the model is unreachable');
    return this.version;
  }

  override async compute(inputs: readonly string[]) {
    return inputs.map((id) =>
      this.failing.has(id)
        ? { error: `the model refused ${id}` }
        : { value: { loud: id.toUpperCase() } },
    );
  }
}

// Notes loaded into a file of folder, whose ids the test sets. pipeline gives
// one with the derived datasets that it names. The source fails while it is
// down.
function notes(folder: string) {
  const upstream = { ids: ['a', 'b'], down: false };
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes that the test sets.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => {
          if (upstream.down) throw new Error('the store is gone');
          return upstream.ids.map((id) => ({ id }));
        },
      },
    },
  });
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(folder, 'data.sqlite') }),
  );
  const table = destination.table('notes');
  const rule = new Shout();
  const shouted = (from: SQLiteTable | View = table) =>
    new ComputedDataset({
      into: destination,
      name: 'shouted',
      description: 'Each note, loud.',
      from: [from],
      compute: rule,
    });
  const chosen = new View({
    into: destination,
    name: 'chosen',
    description: 'The chosen notes.',
    columns: { id: 'Note id.' },
    sql: 'SELECT id FROM notes',
  });
  const pipeline = (...derived: DerivedDataset<SQLiteTable>[]) =>
    new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [new Copy(source.streams.notes, table)],
        }),
      ],
      derived,
      admission: new SemaphoreSlim(1),
    });
  return {
    upstream,
    rule,
    shouted,
    chosen,
    pipeline,
    path: destination.path,
  };
}

// The statuses of a file without the as_of of each, which the clock gives.
function statuses(path: string) {
  const { complete, datasets } = readDerivedStatus(path);
  return {
    complete,
    datasets: datasets.map(({ asOf: _, ...status }) => status),
  };
}

const counts = { inputs: 2, computed: 2, empty: 0, failed: 0, pending: 0 };

test('readDerivedStatus gives a current view and a current computed dataset, by name, as complete, the computed one with its counts and the fingerprint of its rule', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, pipeline, shouted, chosen } = notes(scratch.path);

  await pipeline(shouted(), chosen).run();

  const stored = storedRows(
    path,
    'SELECT as_of FROM derived_status ORDER BY dataset',
  );
  assert.deepEqual(readDerivedStatus(path), {
    complete: true,
    datasets: [
      {
        dataset: 'chosen',
        kind: 'view',
        state: 'current',
        complete: true,
        asOf: stored[0]?.as_of,
        error: null,
      },
      {
        dataset: 'shouted',
        kind: 'computed',
        state: 'current',
        complete: true,
        asOf: stored[1]?.as_of,
        error: null,
        ...counts,
        rule: 'shout-1',
      },
    ],
  });
  assert.ok(stored.every(({ as_of }) => typeof as_of === 'string'));
});

test('readDerivedStatus gives a computed dataset whose rule failed on one row as current and not complete', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, rule, pipeline, shouted } = notes(scratch.path);
  rule.failing.add('b');

  await pipeline(shouted()).run();

  assert.deepEqual(statuses(path), {
    complete: false,
    datasets: [
      {
        dataset: 'shouted',
        kind: 'computed',
        state: 'current',
        complete: false,
        error: null,
        ...counts,
        computed: 1,
        failed: 1,
        rule: 'shout-1',
      },
    ],
  });
});

test('readDerivedStatus is not complete while one of two datasets is not', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, rule, pipeline, shouted, chosen } = notes(scratch.path);
  rule.failing.add('b');

  await pipeline(chosen, shouted()).run();

  const { complete, datasets } = readDerivedStatus(path);
  assert.deepEqual(
    {
      complete,
      datasets: datasets.map((status) => [status.dataset, status.complete]),
    },
    {
      complete: false,
      datasets: [
        ['chosen', true],
        ['shouted', false],
      ],
    },
  );
});

test('readDerivedStatus lists each dataset that waits on a first run, which has no relation yet, as waiting, with no counts', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, upstream, pipeline, shouted, chosen } = notes(scratch.path);
  upstream.down = true;

  await assert.rejects(pipeline(chosen, shouted()).run(), PipelineError);

  const waiting = {
    state: 'waiting',
    complete: false,
    asOf: null,
    error: null,
  };
  assert.deepEqual(readDerivedStatus(path), {
    complete: false,
    datasets: [
      { dataset: 'chosen', kind: 'view', ...waiting },
      { dataset: 'shouted', kind: 'computed', ...waiting, rule: null },
    ],
  });
});

test('readDerivedStatus gives the error of a refresh that failed, with no counts on the first run, and with the counts and the rule of the last good refresh after one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, rule, pipeline, shouted } = notes(scratch.path);
  const run = () => pipeline(shouted()).run();

  rule.reachable = false;
  await assert.rejects(run(), DerivedDatasetError);
  const first = statuses(path);
  rule.reachable = true;
  await run();
  rule.reachable = false;
  await assert.rejects(run(), DerivedDatasetError);

  const failed = {
    dataset: 'shouted',
    kind: 'computed',
    state: 'failed',
    complete: false,
    error: 'the model is unreachable',
  };
  assert.deepEqual(
    { first, later: statuses(path) },
    {
      first: { complete: false, datasets: [{ ...failed, rule: null }] },
      later: {
        complete: false,
        datasets: [{ ...failed, ...counts, rule: 'shout-1' }],
      },
    },
  );
});

test('readDerivedStatus gives the rule of a computed dataset that has no input rows, over a table or a view', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, upstream, pipeline, shouted, chosen } = notes(scratch.path);
  upstream.ids = [];
  const rules = () =>
    readDerivedStatus(path).datasets.flatMap((status) =>
      status.kind === 'computed' ? [[status.complete, status.rule]] : [],
    );

  await pipeline(shouted()).run();
  const overTable = rules();
  using database = open(path);
  database.exec('UPDATE "_elt_derived_status" SET "rule" = NULL');
  await pipeline(chosen, shouted(chosen)).run();

  assert.deepEqual(
    { overTable, overView: rules() },
    { overTable: [[true, 'shout-1']], overView: [[true, 'shout-1']] },
  );
});

test('readDerivedStatus gives the rule of the last refresh that compared the rows: a run that changes nothing keeps it, and a new rule replaces it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, rule, pipeline, shouted } = notes(scratch.path);
  const rules = () =>
    readDerivedStatus(path).datasets.map(
      (status) => status.kind === 'computed' && status.rule,
    );

  await pipeline(shouted()).run();
  await pipeline(shouted()).run();
  const unchanged = rules();
  rule.version = 'shout-2';
  await pipeline(shouted()).run();

  assert.deepEqual(
    { unchanged, changed: rules() },
    { unchanged: ['shout-1'], changed: ['shout-2'] },
  );
});

test('readDerivedStatus leaves out a dataset that the pipeline no longer declares and whose relation was dropped', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, pipeline, shouted, chosen } = notes(scratch.path);
  await pipeline(chosen, shouted()).run();
  {
    using database = open(path);
    database.exec('DROP VIEW chosen');
  }

  await pipeline(shouted()).run();

  assert.deepEqual(
    {
      stored: storedRows(
        path,
        'SELECT dataset, state FROM derived_status ORDER BY dataset',
      ),
      read: readDerivedStatus(path).datasets.map(({ dataset }) => dataset),
    },
    {
      stored: [
        { dataset: 'chosen', state: 'current' },
        { dataset: 'shouted', state: 'current' },
      ],
      read: ['shouted'],
    },
  );
});

test('readDerivedStatus of a path with no file is not complete and has no datasets', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');

  assert.deepEqual(readDerivedStatus(join(scratch.path, 'data.sqlite')), {
    complete: false,
    datasets: [],
  });
});

test('readDerivedStatus of a warehouse that no run used is not complete and has no datasets', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path } = notes(scratch.path);

  assert.deepEqual(readDerivedStatus(path), { complete: false, datasets: [] });
});

// The two objects as elt-sqlite declared them before derived_status had a
// rule.
const formerObjects = new Map([
  [
    'CREATE TABLE "_elt_derived_status"',
    `CREATE TABLE "_elt_derived_status" (
    "dataset" TEXT PRIMARY KEY,
    "kind" TEXT NOT NULL CHECK ("kind" IN ('view', 'computed')),
    "state" TEXT NOT NULL CHECK ("state" IN ('waiting', 'refreshing', 'current', 'failed')),
    "as_of" TEXT, "refreshed_at" TEXT, "refreshing_since" TEXT, "error" TEXT,
    "inputs" INTEGER, "computed" INTEGER, "empty" INTEGER, "failed" INTEGER, "pending" INTEGER
  ) STRICT`,
  ],
  [
    'CREATE VIEW "derived_status"',
    `CREATE VIEW "derived_status" AS SELECT "dataset", "kind", "state", "as_of", "refreshed_at", "refreshing_since", "error", "inputs", "computed", "empty", "failed", "pending" FROM "_elt_derived_status" ORDER BY "dataset"`,
  ],
]);

test('a warehouse that an elt-sqlite with no rule in derived_status made reads as not complete, with no datasets, until the host applies the declaration, which keeps every row, and its rule is null until a refresh compares the rows', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, upstream, pipeline, shouted, chosen } = notes(scratch.path);
  const run = () => pipeline(chosen, shouted()).run();
  const former = new SqliteDeclaration(
    warehouse.statements.map(
      (statement) =>
        formerObjects
          .entries()
          .find(([start]) => statement.startsWith(start))?.[1] ?? statement,
    ),
    { name: '@eltjs/elt-sqlite/warehouse' },
  );
  const rows = () => ({
    derived: storedRows(
      path,
      'SELECT dataset, kind, state, as_of, refreshed_at, inputs, computed, empty, failed, pending FROM derived_status',
    ),
    attempts: storedRows(path, 'SELECT * FROM _elt_sync_attempts'),
    coverage: storedRows(path, 'SELECT * FROM _elt_extraction_coverage'),
    commits: storedRows(path, 'SELECT * FROM _elt_commits'),
    notes: storedRows(path, 'SELECT * FROM raw_notes'),
    shouted: storedRows(path, 'SELECT * FROM raw_shouted'),
  });
  const shoutedRule = () =>
    readDerivedStatus(path).datasets.flatMap((status) =>
      status.kind === 'computed' ? [[status.complete, status.rule]] : [],
    );
  await run();
  {
    using database = open(path);
    former.apply(database, { rows: 'keep' });
  }
  const columns = storedRows(
    path,
    `SELECT name FROM pragma_table_info('_elt_derived_status') WHERE name = 'rule'`,
  );
  const before = { rows: rows(), pass: readPassStatus(path) };
  const unread = readDerivedStatus(path);

  {
    using database = open(path);
    warehouse.apply(database, { rows: 'keep' });
  }

  assert.deepEqual(
    { columns, unread },
    { columns: [], unread: { complete: false, datasets: [] } },
  );
  assert.deepEqual(rows(), before.rows);
  assert.deepEqual(
    Object.values(before.rows).map((stored) => stored.length > 0),
    [true, true, true, true, true, true],
  );
  assert.equal(before.pass.pass, null);
  assert.equal(readPassStatus(path).pass?.state, 'succeeded');
  assert.deepEqual(shoutedRule(), [[true, null]]);
  await run();
  assert.deepEqual(shoutedRule(), [[true, null]]);
  upstream.ids = ['a', 'b', 'c'];
  await run();
  assert.deepEqual(shoutedRule(), [[true, 'shout-1']]);
});

test('a warehouse of an elt-sqlite with no skipped datasets reads as not complete until the host applies the declaration, which keeps each status, and then takes a skipped one', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const { path, pipeline, shouted, chosen } = notes(scratch.path);
  const former = new SqliteDeclaration(
    warehouse.statements.map((statement) =>
      statement
        .replace(`'failed', 'skipped')`, `'failed')`)
        .replace(/, "skipped_by" TEXT,\n.*IS NOT NULL\)\)/, '')
        .replace(' "skipped_by",', ''),
    ),
    { name: '@eltjs/elt-sqlite/warehouse' },
  );
  await pipeline(chosen, shouted()).run();
  const before = readDerivedStatus(path);
  {
    using database = open(path);
    former.apply(database, { rows: 'keep' });
  }
  const columns = storedRows(
    path,
    `SELECT name FROM pragma_table_info('_elt_derived_status') WHERE name = 'skipped_by'`,
  );
  const unread = readDerivedStatus(path);

  using database = open(path);
  warehouse.apply(database, { rows: 'keep' });
  const kept = readDerivedStatus(path);
  await new SQLiteDerivedStatus(
    database,
    'shouted',
    'computed',
    globalThis,
    new Claim({ dataset: 'shouted', held: [] }),
  ).skipped('chosen');

  assert.deepEqual(columns, []);
  assert.deepEqual(unread, { complete: false, datasets: [] });
  assert.deepEqual(kept, before);
  assert.deepEqual(
    storedRows(
      path,
      `SELECT state, skipped_by FROM derived_status WHERE dataset = 'shouted'`,
    ),
    [{ state: 'skipped', skipped_by: 'chosen' }],
  );
});
