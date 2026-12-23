import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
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
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  View,
  readDerivedStatus,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions for readers,
// with a session of an administrator. The host applied the warehouse, unless
// the test says that it applied nothing.
async function scratch({ applied = true } = {}) {
  const database = await sqlServer.database();
  const login: SqlServerLogin = {
    server: database.host,
    port: database.port,
    database: database.database,
    user: database.user,
    password: database.password,
    trustServerCertificate: true,
  };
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
