import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SqlServer } from '@testrig/sqlserver';
import { SemaphoreSlim } from '@zukhruf/async';

import {
  Claim,
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  Rule,
  type RuleResult,
  type RuleValues,
  TakenError,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  View,
  warehouse,
} from './index.ts';
import { passwordLogin } from './testing/password-login.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

// A database of its own, with the row versions that the destination needs
// and the warehouse that a host applies before the first load, and a
// session of an administrator, who changes it as a person does.
async function scratch() {
  const database = await sqlServer.database();
  const login = passwordLogin(database.config);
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
// each ref in failing, and a ref in throwing fails its call.
class Refs extends Rule<string, typeof written, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The ref.' };
  override readonly output = written;
  override batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  readonly failing = new Set<string>();
  readonly throwing = new Set<string>();
  // What another program does while the rule computes an input, which is then
  // gone.
  readonly meanwhile = new Map<string, () => Promise<void>>();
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
    if (inputs.some((input) => this.throwing.has(input)))
      throw new Error('the model is down');
    const results: RuleResult<RuleValues<typeof written>>[] = [];
    for (const input of inputs) {
      const other = this.meanwhile.get(input);
      this.meanwhile.delete(input);
      await other?.();
      if (other !== undefined) results.push({ gone: true });
      else if (this.failing.has(input))
        results.push({ error: `the rule refused ${input}` });
      else results.push({ value: { text: `${input} @ ${this.version}` } });
    }
    return results;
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
  const seen = new View({
    into: destination,
    name: 'seen',
    description: 'Each item.',
    columns: { id: 'Item id.', ref: 'The ref.' },
    sql: 'SELECT [id], [ref] FROM marts.items',
  });
  const over = (from: readonly (typeof items | View)[], name: string) =>
    new ComputedDataset({
      into: destination,
      name,
      description: 'The text of each ref an item names.',
      from,
      compute: rule,
    });
  const dataset = over(notes ? [items, notesTable] : [items], 'ref_text');
  const making = (derived: readonly (View | ComputedDataset<string>)[]) =>
    new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login }),
      connections,
      derived,
      admission: new SemaphoreSlim(1),
    });
  const pipeline = making([dataset]);
  // The pipeline of another program, whose dataset reads a view of the items.
  const viewed = making([seen, over([seen], 'ref_text')]);
  // The pipeline of another program, which spells the name of the dataset in
  // another case: one table in a database whose collation ignores case.
  const respelled = making([over([items], 'Ref_Text')]);
  // A refresh of the dataset alone, as the pipeline asks for one after a
  // commit, for a state of the inputs that only a person makes by hand.
  const refresh = async (signal: AbortSignal) => {
    const catalog = await source.discover({ signal });
    return dataset.refresh({
      copies: connections.flatMap(
        (connection) => connection.configure(catalog).configured,
      ),
      clock: globalThis,
      trigger: {
        kind: 'commit',
        tried: new Set(),
        claim: new Claim({ dataset: dataset.name, held: [] }),
        leavesForeignRow: () => {},
      },
    });
  };
  return { host, rule, pipeline, viewed, respelled, refresh };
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

test('after an update of the rule fails after its first batch, the rule before it makes again the output that the update wrote, with no input changed', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  refs.rule.batch = 1;
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  refs.rule.throwing.add('b');
  await assert.rejects(refs.pipeline.run(), /the model is down/);
  const left = plain(await database.admin.query(outputs, {}));
  refs.rule.version = 'refs-1';
  refs.rule.throwing.clear();

  await refs.pipeline.run();

  assert.deepEqual(left, [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
});

test('after a program of another rule that reads a view made each output, the program before it makes each again, with no input changed, and then reads no input row', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [{ id: '1', ref: 'a' }];
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  await refs.viewed.run();
  const left = plain(await database.admin.query(outputs, {}));
  refs.rule.version = 'refs-1';

  await refs.pipeline.run();
  const back = plain(await database.admin.query(outputs, {}));
  refs.rule.rows = [];
  await refs.pipeline.run();

  assert.deepEqual(
    { left, back, rows: refs.rule.rows },
    {
      left: [{ ref: 'a', rule: 'refs-2', text: 'a @ refs-2' }],
      back: [{ ref: 'a', rule: 'refs-1', text: 'a @ refs-1' }],
      rows: [],
    },
  );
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

test('after an update that spells the name of the dataset in another case fails after its first batch, the program before it makes each output that the update wrote again, with no input changed, and then reads no input row', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  refs.rule.batch = 1;
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  refs.rule.throwing.add('b');
  await assert.rejects(refs.respelled.run(), /the model is down/);
  const left = plain(await database.admin.query(outputs, {}));
  refs.rule.version = 'refs-1';
  refs.rule.throwing.clear();

  await refs.pipeline.run();
  const back = plain(await database.admin.query(outputs, {}));
  refs.rule.rows = [];
  await refs.pipeline.run();

  assert.deepEqual(
    { left, back, rows: refs.rule.rows },
    {
      left: [
        { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
        { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
      ],
      back: [
        { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
        { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
      ],
      rows: [],
    },
  );
});

test('after an update that spells the name of the dataset in another case succeeds, the program before it makes each output that the update wrote again, with no input changed, and then reads no input row', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  refs.rule.batch = 1;
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  await refs.respelled.run();
  const left = plain(await database.admin.query(outputs, {}));
  refs.rule.version = 'refs-1';

  await refs.pipeline.run();
  const back = plain(await database.admin.query(outputs, {}));
  refs.rule.rows = [];
  await refs.pipeline.run();

  assert.deepEqual(
    { left, back, rows: refs.rule.rows },
    {
      left: [
        { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
        { ref: 'b', rule: 'refs-2', text: 'b @ refs-2' },
      ],
      back: [
        { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
        { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
      ],
      rows: [],
    },
  );
});

test('a refresh whose load another program closed keeps no position, so the next run makes each output that the other program wrote again', async () => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  const other = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.host.items = [...refs.host.items, { id: '3', ref: 'c' }];
  other.host.items = refs.host.items;
  other.rule.version = 'refs-2';
  let left: readonly unknown[] = [];
  // This program then writes no row, so no write of it meets its closed load.
  refs.rule.meanwhile.set('c', async () => {
    await other.viewed.run();
    left = plain(await database.admin.query(outputs, {}));
  });
  await assert.rejects(
    refs.pipeline.run(),
    (error) =>
      error instanceof DerivedDatasetError && error.cause instanceof TakenError,
  );

  await refs.pipeline.run();

  assert.deepEqual(left, [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
    { ref: 'b', rule: 'refs-2', text: 'b @ refs-2' },
    { ref: 'c', rule: 'refs-2', text: 'c @ refs-2' },
  ]);
  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
    { ref: 'c', rule: 'refs-1', text: 'c @ refs-1' },
  ]);
});

test('a refresh that spells the name of the dataset in another case closes the load of the one that runs, which then writes no row over those of the later one', async (t) => {
  await using database = await scratch();
  const refs = refsImport(database.login, { notes: false });
  const other = refsImport(database.login, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  other.host.items = refs.host.items;
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  other.rule.version = 'refs-3';
  refs.rule.meanwhile.set('a', async () => {
    await other.respelled.run();
  });

  await assert.rejects(
    refs.refresh(t.signal),
    /A later refresh of dataset ref_text closed this one/,
  );

  assert.deepEqual(plain(await database.admin.query(outputs, {})), [
    { ref: 'a', rule: 'refs-3', text: 'a @ refs-3' },
    { ref: 'b', rule: 'refs-3', text: 'b @ refs-3' },
  ]);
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
