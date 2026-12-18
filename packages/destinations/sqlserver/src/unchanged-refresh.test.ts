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
  Rule,
  type RuleResult,
  type RuleValues,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

// A database of its own, with the row versions that the destination needs
// and the warehouse that a host applies before the first load, and a
// session of an administrator, who changes it as a person does.
async function scratch() {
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
  {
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

const written = {
  text: { type: 'text', description: 'The ref, with the version of the rule.' },
} as const;

// A rule over the ref of each row, which records the columns of each row it
// reads and counts each identity it gives; its version is its identity and
// its fingerprint, and a test changes it as a new model would. It refuses
// each ref in failing.
class Refs extends Rule<string, typeof written, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The ref.' };
  override readonly output = written;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  readonly failing = new Set<string>();
  version = 'refs-1';
  rows: string[][] = [];
  identities = 0;

  override read(row: LoadedRow<'ref'>) {
    this.rows.push(Object.keys(row));
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async identity() {
    this.identities += 1;
    return this.version;
  }

  override async fingerprint() {
    return this.version;
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof written>>[]> {
    return inputs.map((input) =>
      this.failing.has(input)
        ? { error: `the rule refused ${input}` }
        : { value: { text: `${input} @ ${this.version}` } },
    );
  }
}

// A host whose items name refs, which the dataset reads, and whose notes it
// reads only when from names them; the test sets both between runs.
function refsImport(login: SqlServerLogin, { notes }: { notes: boolean }) {
  const host: {
    items: readonly { readonly id: string; readonly ref: string }[];
    notes: readonly { readonly id: string }[];
  } = { items: [], notes: [] };
  const source = new IterableSource({
    identity: 'refs',
    streams: {
      items: {
        description: 'The items that the test sets.',
        jsonSchema: {
          type: 'object',
          description: 'An item naming a ref.',
          properties: {
            id: { type: 'string', description: 'Item id.' },
            ref: { type: 'string', description: 'The ref.' },
          },
          required: ['id', 'ref'],
        },
        primaryKey: ['id'],
        deletions: 'closed-world',
        snapshot: () => host.items,
      },
      notes: {
        description: 'The notes that the test sets.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => host.notes,
      },
    },
  });
  const destination = new SqlServerDestination({ login });
  const items = destination.table('items');
  const notesTable = destination.table('notes');
  const rule = new Refs();
  const connections = [
    new Connection({
      name: 'refs',
      source,
      destination,
      steps: [
        new Copy(source.streams.items, items),
        new Copy(source.streams.notes, notesTable),
      ],
    }),
  ];
  const dataset = new ComputedDataset({
    into: destination,
    name: 'ref_text',
    description: 'The text of each ref an item names.',
    from: notes ? [items, notesTable] : [items],
    compute: rule,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections,
    derived: [dataset],
    admission: new SemaphoreSlim(1),
  });
  // A refresh of the dataset alone, as the pipeline asks for one after a
  // commit, for a state of the inputs that only a person makes by hand.
  const refresh = async (signal: AbortSignal) => {
    const catalog = await source.discover({ signal });
    return dataset.refresh({
      copies: connections.flatMap(
        (connection) => connection.configure(catalog).configured,
      ),
      clock: globalThis,
      trigger: { kind: 'commit', tried: new Set() },
    });
  };
  return { host, rule, pipeline, refresh };
}

const plain = (rows: readonly Record<string, unknown>[]) =>
  rows.map((row) => ({ ...row }));

const outputs =
  'SELECT [ref], [rule], [text] FROM marts.ref_text ORDER BY [ref]';

test('a run whose commits changed none of the inputs of a computed dataset reads no input row and asks the rule for no identity, and the dataset stays current with its counts', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.host.notes = [{ id: 'n1' }];
  refs.rule.rows = [];
  refs.rule.identities = 0;

  await refs.pipeline.run();

  assert.deepEqual(
    {
      rows: refs.rule.rows.length,
      identities: refs.rule.identities,
      notes: plain(
        await database.admin.query(
          'SELECT COUNT(*) AS [n] FROM marts.notes',
          {},
        ),
      ),
      outputs: plain(await database.admin.query(outputs, {})),
      status: plain(
        await database.admin.query(
          "SELECT [state], CAST([inputs] AS int) AS [inputs], CAST([computed] AS int) AS [computed], CAST([failed] AS int) AS [failed], CAST([pending] AS int) AS [pending] FROM marts.derived_status WHERE [dataset] = N'marts.ref_text'",
          {},
        ),
      ),
    },
    {
      rows: 0,
      identities: 0,
      notes: [{ n: 1 }],
      outputs: [
        { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
        { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
      ],
      status: [
        { state: 'current', inputs: 2, computed: 2, failed: 0, pending: 0 },
      ],
    },
  );
});

test('a refresh gives the rule only the columns that it reads from each input, and none from an input that has none of them', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: true });
  refs.host.items = [{ id: '1', ref: 'a' }];
  refs.host.notes = [{ id: 'n1' }];

  await refs.pipeline.run();

  assert.deepEqual(
    [...new Set(refs.rule.rows.map((columns) => JSON.stringify(columns)))],
    ['["ref"]', '[]'],
  );
});

test('after an input row is inserted, one updated and one deleted, the next refresh makes the outputs of a full compare, and the output of the gone input is deleted', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.host.items = [
    { id: '1', ref: 'a2' },
    { id: '3', ref: 'c' },
  ];

  await refs.pipeline.run();

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a2', rule: 'refs-1', text: 'a2 @ refs-1' },
    { ref: 'c', rule: 'refs-1', text: 'c @ refs-1' },
  ]);
});

test('a new fingerprint of the rule makes the next refresh read its inputs and make each output again, with no input changed', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [{ id: '1', ref: 'a' }];
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';

  await refs.pipeline.run();

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
  ]);
});

test('a failed output row makes the refresh after the passes read its inputs and try it again, with no input changed', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  refs.rule.failing.add('b');
  await refs.pipeline.run();
  refs.rule.failing.clear();

  await refs.pipeline.run();

  assert.deepEqual(
    plain(
      await database.admin.query(
        'SELECT [ref], [status], [text] FROM marts.ref_text ORDER BY [ref]',
        {},
      ),
    ),
    [
      { ref: 'a', status: 'computed', text: 'a @ refs-1' },
      { ref: 'b', status: 'computed', text: 'b @ refs-1' },
    ],
  );
});

test('an input table made again by hand, with rows of commits before the last refresh, makes the next refresh read it in full', async (t) => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // The table made again keeps the commit of each row, and writes no
  // history of the row it leaves out, so only its identity tells.
  await database.admin.query(
    `DECLARE @view nvarchar(max) = OBJECT_DEFINITION(OBJECT_ID(N'marts.items'));
     SELECT * INTO _warehouse.raw_items_again FROM _warehouse.raw_items WHERE [id] = N'1';
     DROP VIEW marts.items;
     DROP TABLE _warehouse.raw_items;
     EXEC sp_rename N'_warehouse.raw_items_again', N'raw_items';
     EXEC (@view);`,
    {},
  );

  await refs.refresh(t.signal);

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
  ]);
});

test('a refresh whose last position is before min_valid reads its inputs in full, as the history that would show a change may be gone', async (t) => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // A row removed with no history row stands in for a removal whose history
  // the retention deleted, which moved min_valid past every commit so far.
  await database.admin.query(
    `DELETE FROM _warehouse.raw_items WHERE [id] = N'2';
     UPDATE _warehouse._elt_epoch SET [min_valid] = (SELECT MAX(CAST([number] AS bigint)) FROM _warehouse._elt_commits), [expired_by] = N'retention';`,
    {},
  );

  await refs.refresh(t.signal);

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
  ]);
});

test('a database with another epoch than the position makes the next refresh read its inputs in full, as its commit numbers start again', async (t) => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // A row removed with no history row is a change that only a full read
  // finds.
  await database.admin.query(
    `DELETE FROM _warehouse.raw_items WHERE [id] = N'2';
     UPDATE _warehouse._elt_epoch SET [epoch] = N'another';`,
    {},
  );

  await refs.refresh(t.signal);

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
  ]);
});

test('a table of the dataset dropped by hand makes the next refresh compare its inputs and make the table again, with no input changed', async (t) => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  await database.admin.query('DROP TABLE _warehouse.raw_ref_text', {});

  await refs.refresh(t.signal);

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
});
