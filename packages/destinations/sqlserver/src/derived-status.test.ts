import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';
import { SchemaDriftError } from '@zukhruf/schema-drift';
import { SqlServerDeclaration } from '@zukhruf/schema-drift/sqlserver';

import {
  Claim,
  Connection,
  Copy,
  IterableSource,
  type LoadedRow,
  Pipeline,
  UniformRule,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDerivedStatus,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  View,
  readDerivedStatus,
  warehouse,
} from './index.ts';
import { passwordLogin } from './testing/password-login.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers,
// with a session of an administrator. The host applied the warehouse, unless
// the test says that it applied nothing.
async function scratch({ applied = true } = {}) {
  const database = await sqlServer.database();
  const login = passwordLogin(database.config);
  const admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  if (applied) {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  return {
    login,
    admin,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule that refuses each input in failing.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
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
    return 'shout-1';
  }

  override async compute(inputs: readonly string[]) {
    return inputs.map((id) =>
      this.failing.has(id)
        ? { error: `the model refused ${id}` }
        : { value: { loud: id.toUpperCase() } },
    );
  }
}

// The pipeline of two notes, the view chosen over them and the computed
// dataset shouted, which rule makes from each note.
function notesPipeline(login: SqlServerLogin, rule: Shout) {
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'Two notes.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => [{ id: 'a' }, { id: 'b' }],
      },
    },
  });
  const destination = new SqlServerDestination({ login });
  const table = destination.table('notes');
  return new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, table)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [table],
        compute: rule,
      }),
      new View({
        into: destination,
        name: 'chosen',
        description: 'The chosen notes.',
        columns: { id: 'Note id.' },
        sql: 'SELECT id FROM marts.notes',
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

const isoText = (value: unknown) =>
  value instanceof Date ? value.toISOString() : assert.fail(String(value));

test(
  'readDerivedStatus gives a current view and a current computed dataset, by name, as complete, the computed one with its counts and the fingerprint of its rule',
  { skip: emulation },
  async () => {
    await using database = await scratch();

    await notesPipeline(database.login, new Shout()).run();

    const stored = await database.admin.query(
      'SELECT [as_of] FROM marts.derived_status ORDER BY [dataset]',
      {},
    );
    assert.deepEqual(await readDerivedStatus(database.login), {
      complete: true,
      datasets: [
        {
          dataset: 'marts.chosen',
          kind: 'view',
          state: 'current',
          complete: true,
          asOf: isoText(stored[0]?.as_of),
          error: null,
        },
        {
          dataset: 'marts.shouted',
          kind: 'computed',
          state: 'current',
          complete: true,
          asOf: isoText(stored[1]?.as_of),
          error: null,
          inputs: 2,
          computed: 2,
          empty: 0,
          failed: 0,
          pending: 0,
          rule: 'shout-1',
        },
      ],
    });
  },
);

test(
  'readDerivedStatus gives a computed dataset whose rule failed on one row as current and not complete, and leaves out a view that was dropped',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const rule = new Shout();
    rule.failing.add('b');
    await notesPipeline(database.login, rule).run();
    await database.admin.query('DROP VIEW marts.chosen', {});

    const { complete, datasets } = await readDerivedStatus(database.login);

    assert.deepEqual(
      { complete, datasets: datasets.map(({ asOf: _, ...status }) => status) },
      {
        complete: false,
        datasets: [
          {
            dataset: 'marts.shouted',
            kind: 'computed',
            state: 'current',
            complete: false,
            error: null,
            inputs: 2,
            computed: 1,
            empty: 0,
            failed: 1,
            pending: 0,
            rule: 'shout-1',
          },
        ],
      },
    );
  },
);

test(
  'readDerivedStatus is not complete and has no datasets for a database where the host applied no warehouse, for one whose warehouse no run used, and for one whose derived_status is of a version with no rule',
  { skip: emulation },
  async () => {
    await using bare = await scratch({ applied: false });
    await using unused = await scratch();
    await using former = await scratch();
    await notesPipeline(former.login, new Shout()).run();
    await former.admin.query(
      'ALTER TABLE _warehouse.derived_status DROP COLUMN [rule]',
      {},
    );
    await former.admin.query(
      'ALTER VIEW marts.derived_status AS SELECT * FROM _warehouse.derived_status',
      {},
    );

    assert.deepEqual(
      [
        await readDerivedStatus(bare.login),
        await readDerivedStatus(unused.login),
        await readDerivedStatus(former.login),
      ],
      [
        { complete: false, datasets: [] },
        { complete: false, datasets: [] },
        { complete: false, datasets: [] },
      ],
    );
  },
);

test(
  'a warehouse with no skipped datasets is stale until the host applies the declaration, which keeps each status, and then takes a skipped one',
  { skip: emulation },
  async () => {
    await using database = await scratch({ applied: false });
    const { admin } = database;
    const former = new SqlServerDeclaration(
      warehouse.statements.map((statement) =>
        statement
          .replace(`N'failed', N'skipped')`, `N'failed')`)
          .replace(/, \[skipped_by\] nvarchar\(300\) NULL,\n.*IS NULL\)\)/, ''),
      ),
      { name: '@eltjs/elt-sqlserver/warehouse', ledgerSchema: '_warehouse' },
    );
    await former.apply(admin, { rows: 'keep' });
    await admin.query(
      `INSERT INTO [_warehouse].[derived_status] ([dataset], [kind], [state], [error]) VALUES (N'marts.kept', N'computed', N'current', NULL), (N'marts.broken', N'view', N'failed', N'refused')`,
      {},
    );
    const stale = await warehouse.check(admin).then(
      () => assert.fail('the former warehouse fits'),
      (error: unknown) => error,
    );

    await warehouse.apply(admin, { rows: 'keep' });
    const statuses = async () =>
      (
        await admin.query(
          'SELECT [dataset], [state], [error], [skipped_by] FROM [_warehouse].[derived_status] ORDER BY [dataset]',
          {},
        )
      ).map((row) => ({ ...row }));
    const kept = await statuses();
    await new SqlServerDerivedStatus(
      admin,
      'marts.kept',
      'computed',
      globalThis,
      new Claim({ dataset: 'kept', held: [] }),
    ).skipped('broken');

    assert.ok(stale instanceof SchemaDriftError, String(stale));
    const broken = {
      dataset: 'marts.broken',
      state: 'failed',
      error: 'refused',
      skipped_by: null,
    };
    const row = { dataset: 'marts.kept', error: null };
    assert.deepEqual(kept, [
      broken,
      { ...row, state: 'current', skipped_by: null },
    ]);
    assert.deepEqual(await statuses(), [
      broken,
      { ...row, state: 'skipped', skipped_by: 'broken' },
    ]);
  },
);
