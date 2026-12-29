import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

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

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  View,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const written = {
  text: { type: 'text', description: 'The ref, with the version of the rule.' },
} as const;

// A rule over the ref of each row, which counts each row it reads and each
// identity it gives; its version is its identity and its fingerprint, and a
// test changes it as a new model would. A ref in throwing fails its call.
class Refs extends Rule<string, typeof written, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The ref.' };
  override readonly output = written;
  override batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  readonly throwing = new Set<string>();
  // What another program does while the rule computes an input, which is then
  // gone.
  readonly meanwhile = new Map<string, () => Promise<void>>();
  version = 'refs-1';
  rows = 0;
  identities = 0;

  override read(row: LoadedRow<'ref'>) {
    this.rows += 1;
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
      results.push(
        other === undefined
          ? { value: { text: `${input} @ ${this.version}` } }
          : { gone: true },
      );
    }
    return results;
  }
}

// A host whose items name refs, which the dataset reads, and whose notes it
// does not read; the test sets both between runs.
function refsImport(url: string) {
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
  const destination = new PostgresDestination({ url });
  const items = destination.table('items');
  const rule = new Refs();
  const connections = [
    new Connection({
      name: 'refs',
      source,
      destination,
      steps: [
        new Copy(source.streams.items, items),
        new Copy(source.streams.notes, destination.table('notes')),
      ],
    }),
  ];
  const seen = new View({
    into: destination,
    name: 'seen',
    description: 'Each item.',
    columns: { id: 'Item id.', ref: 'The ref.' },
    sql: 'SELECT id, ref FROM marts.items',
  });
  const over = (from: typeof items | View) =>
    new ComputedDataset({
      into: destination,
      name: 'ref_text',
      description: 'The text of each ref an item names.',
      from: [from],
      compute: rule,
    });
  const dataset = over(items);
  const making = (derived: readonly (View | ComputedDataset<string>)[]) =>
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
      connections,
      derived,
      admission: new SemaphoreSlim(1),
    });
  const pipeline = making([dataset]);
  // The pipeline of another program, whose dataset reads a view of the items.
  const viewed = making([seen, over(seen)]);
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
  return { host, rule, pipeline, viewed, refresh };
}

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

const outputs = 'SELECT ref, rule, text FROM marts.ref_text ORDER BY ref';

test('a run whose commits changed none of the inputs of a computed dataset reads no input row and asks the rule for no identity, and the dataset stays current with its counts', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.host.notes = [{ id: 'n1' }];
  refs.rule.rows = 0;
  refs.rule.identities = 0;

  await refs.pipeline.run();

  assert.deepEqual(
    {
      rows: refs.rule.rows,
      identities: refs.rule.identities,
      notes: (
        await sql<{ n: number }[]>`SELECT count(*)::int AS n FROM marts.notes`
      )[0]?.n,
      outputs: [...(await sql.unsafe(outputs))],
      status: [
        ...(await sql`
          SELECT state, inputs::int, computed::int, failed::int, pending::int
          FROM marts.derived_status WHERE dataset = 'marts.ref_text'`),
      ],
    },
    {
      rows: 0,
      identities: 0,
      notes: 1,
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

test('after an input row is inserted, one updated and one deleted, the next refresh makes the outputs of a full compare, and the output of the gone input is deleted', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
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

  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [
      { ref: 'a2', rule: 'refs-1', text: 'a2 @ refs-1' },
      { ref: 'c', rule: 'refs-1', text: 'c @ refs-1' },
    ],
  );
});

test('a new fingerprint of the rule makes the next refresh read its inputs and make each output again, with no input changed', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [{ id: '1', ref: 'a' }];
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';

  await refs.pipeline.run();

  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [{ ref: 'a', rule: 'refs-2', text: 'a @ refs-2' }],
  );
});

test('after an update of the rule fails after its first batch, the rule before it makes again the output that the update wrote, with no input changed', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  refs.rule.batch = 1;
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  refs.rule.throwing.add('b');
  await assert.rejects(refs.pipeline.run(), /the model is down/);
  const left = [...(await sql.unsafe(outputs))];
  refs.rule.version = 'refs-1';
  refs.rule.throwing.clear();

  await refs.pipeline.run();

  assert.deepEqual(left, [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [
      { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
      { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
    ],
  );
});

test('after a program of another rule that reads a view made each output, the program before it makes each again, with no input changed, and then reads no input row', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [{ id: '1', ref: 'a' }];
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  await refs.viewed.run();
  const left = [...(await sql.unsafe(outputs))];
  refs.rule.version = 'refs-1';

  await refs.pipeline.run();
  const back = [...(await sql.unsafe(outputs))];
  refs.rule.rows = 0;
  await refs.pipeline.run();

  assert.deepEqual(
    { left, back, rows: refs.rule.rows },
    {
      left: [{ ref: 'a', rule: 'refs-2', text: 'a @ refs-2' }],
      back: [{ ref: 'a', rule: 'refs-1', text: 'a @ refs-1' }],
      rows: 0,
    },
  );
});

test('a refresh whose load another program closed keeps no position, so the next run makes each output that the other program wrote again', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  const other = refsImport(url);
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
    left = [...(await sql.unsafe(outputs))];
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
  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [
      { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
      { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
      { ref: 'c', rule: 'refs-1', text: 'c @ refs-1' },
    ],
  );
});

test('an input table made again by hand, with rows of commits before the last refresh, makes the next refresh read it in full', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // The table made again keeps the commit of each row, and writes no
  // history of the row it leaves out, so only its identity tells.
  await sql.begin(async (transaction) => {
    await transaction`CREATE TABLE _warehouse.raw_items_again (LIKE _warehouse.raw_items INCLUDING ALL)`;
    await transaction`INSERT INTO _warehouse.raw_items_again SELECT * FROM _warehouse.raw_items WHERE id = '1'`;
    await transaction`DROP TABLE _warehouse.raw_items CASCADE`;
    await transaction`ALTER TABLE _warehouse.raw_items_again RENAME TO raw_items`;
    await transaction`CREATE VIEW marts.items AS SELECT id, ref FROM _warehouse.raw_items`;
  });

  await refs.refresh(t.signal);

  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [{ ref: 'a', rule: 'refs-1', text: 'a @ refs-1' }],
  );
});

test('a refresh whose last position is before min_valid reads its inputs in full, as the history that would show a change may be gone', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // A row removed with no history row stands in for a removal whose history
  // the retention deleted, which moved min_valid past every commit so far.
  await sql`DELETE FROM _warehouse.raw_items WHERE id = '2'`;
  await sql`UPDATE _warehouse._elt_epoch SET min_valid = (SELECT max(number) FROM _warehouse._elt_commits), expired_by = 'retention'`;

  await refs.refresh(t.signal);

  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [{ ref: 'a', rule: 'refs-1', text: 'a @ refs-1' }],
  );
});

test('a refresh whose stored position it cannot decode resets it and reads its inputs in full, then keeps a position it can read', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const refs = refsImport(url);
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // A position of a format version this code does not know, as one that an
  // older elt kept, and a row removed with no history row, which only a full
  // read finds.
  await sql`UPDATE _warehouse.zukhruf_checkpoints SET version = 1 WHERE position LIKE '{"fingerprint"%'`;
  await sql`DELETE FROM _warehouse.raw_items WHERE id = '2'`;

  await refs.refresh(t.signal);

  assert.deepEqual(
    [...(await sql.unsafe(outputs))],
    [{ ref: 'a', rule: 'refs-1', text: 'a @ refs-1' }],
  );
  assert.deepEqual(
    [
      ...(await sql`SELECT version FROM _warehouse.zukhruf_checkpoints WHERE position LIKE '{"fingerprint"%'`),
    ],
    [{ version: 4 }],
  );
});

test('a refresh whose reader view a person drops after the refresh found its columns, and before it reads it, waits with what it made, as one that finds no reader view waits', async (t) => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using sql = postgres(url, { max: 2, onnotice: () => {} });
  const refs = refsImport(url);
  refs.host.items = [{ id: '1', ref: 'a' }];
  await refs.pipeline.run();
  // A new version makes the next refresh read its inputs.
  refs.rule.version = 'refs-2';
  const person = await sql.reserve();
  try {
    // The read of the reader view waits for this lock; the lookup of its
    // columns in the catalog does not.
    await person`BEGIN`;
    await person`LOCK TABLE marts.items IN ACCESS EXCLUSIVE MODE`;
    const refreshing = refs.refresh(t.signal).then(
      () => 'waited',
      (error: unknown) => error,
    );
    await waitFor(
      async () => {
        const [read] = await sql`
          SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname = current_database() AND wait_event_type = 'Lock'
            AND query = 'SELECT "ref" FROM "marts"."items"'`;
        assert.equal(read?.n, 1);
      },
      { signal: t.signal },
    );
    await person`DROP VIEW marts.items`;
    await person`COMMIT`;

    assert.deepEqual(
      {
        refresh: await refreshing,
        outputs: [...(await sql.unsafe(outputs))],
        status: [
          ...(await sql`
            SELECT state FROM marts.derived_status
            WHERE dataset = 'marts.ref_text'`),
        ],
      },
      {
        refresh: 'waited',
        outputs: [{ ref: 'a', rule: 'refs-1', text: 'a @ refs-1' }],
        status: [{ state: 'waiting' }],
      },
    );
  } finally {
    person.release();
  }
});
