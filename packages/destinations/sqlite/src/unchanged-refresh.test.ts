import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Connection,
  Copy,
  IterableSource,
  type LoadedRow,
  Pipeline,
  Rule,
  type RuleResult,
  type RuleValues,
  UnidentifiedInput,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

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
  // Whether the rule can identify an input, as while the disk of a file is there.
  identified = true;
  computed = 0;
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
    return this.identified
      ? this.version
      : new UnidentifiedInput({ identity: 'the rule itself' });
  }

  override async fingerprint() {
    return this.version;
  }

  override async compute(
    inputs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof written>>[]> {
    this.computed += inputs.length;
    return inputs.map((input) =>
      this.failing.has(input)
        ? { error: `the rule refused ${input}` }
        : { value: { text: `${input} @ ${this.version}` } },
    );
  }
}

// A host whose items name refs, which the dataset reads, and whose notes it
// reads only when from names them; the test sets both between runs.
function refsImport(directory: string, { notes }: { notes: boolean }) {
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
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(directory, 'data.sqlite') }),
  );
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
    history: new SQLiteSyncHistory(),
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
  // The rows of sql, each as a plain object.
  const read = (sql: string) => {
    using database = open(destination.path, { readOnly: true });
    return database
      .prepare(sql)
      .all()
      .map((row) => ({ ...row }));
  };
  // Changes the file as a person does, outside every load.
  const change = (sql: string) => {
    using database = open(destination.path);
    database.exec(sql);
  };
  return {
    host,
    rule,
    pipeline,
    refresh,
    read,
    change,
    connections,
    destination,
    items,
  };
}

const outputs = 'SELECT ref, rule, text FROM ref_text ORDER BY ref';

test('a run whose commits changed none of the inputs of a computed dataset reads no input row and asks the rule for no identity, and the dataset stays current with its counts', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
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
      notes: refs.read('SELECT count(*) AS n FROM notes'),
      outputs: refs.read(outputs),
      status: refs.read(
        "SELECT state, inputs, computed, failed, pending FROM derived_status WHERE dataset = 'ref_text'",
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
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: true });
  refs.host.items = [{ id: '1', ref: 'a' }];
  refs.host.notes = [{ id: 'n1' }];

  await refs.pipeline.run();

  assert.deepEqual(
    [...new Set(refs.rule.rows.map((columns) => JSON.stringify(columns)))],
    ['["ref"]', '[]'],
  );
});

test('after an input row is inserted, one updated and one deleted, the next refresh makes the outputs of a full compare, and the output of the gone input is deleted', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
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

  assert.deepEqual(refs.read(outputs), [
    { ref: 'a2', rule: 'refs-1', text: 'a2 @ refs-1' },
    { ref: 'c', rule: 'refs-1', text: 'c @ refs-1' },
  ]);
});

test('a new fingerprint of the rule makes the next refresh read its inputs and make each output again, with no input changed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [{ id: '1', ref: 'a' }];
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';

  await refs.pipeline.run();

  assert.deepEqual(refs.read(outputs), [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
  ]);
});

test('a failed output row makes the refresh after the passes read its inputs and try it again, with no input changed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  refs.rule.failing.add('b');
  await refs.pipeline.run();
  refs.rule.failing.clear();

  await refs.pipeline.run();

  assert.deepEqual(
    refs.read('SELECT ref, status, text FROM ref_text ORDER BY ref'),
    [
      { ref: 'a', status: 'computed', text: 'a @ refs-1' },
      { ref: 'b', status: 'computed', text: 'b @ refs-1' },
    ],
  );
});

test('an input table made again by hand, with rows of commits before the last refresh, makes the next refresh read it in full', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // The table made again keeps the commit of each row, and writes no
  // history of the row it leaves out, so only its identity tells.
  const [table] = refs.read(
    "SELECT sql FROM sqlite_schema WHERE name = 'raw_items'",
  );
  const [view] = refs.read(
    "SELECT sql FROM sqlite_schema WHERE name = 'items'",
  );
  refs.change(`BEGIN;
    ${String(table?.sql).replace('"raw_items"', '"raw_items_again"')};
    INSERT INTO raw_items_again SELECT * FROM raw_items WHERE id = '1';
    DROP VIEW items;
    DROP TABLE raw_items;
    ALTER TABLE raw_items_again RENAME TO raw_items;
    ${String(view?.sql)};
    COMMIT;`);

  await refs.refresh(t.signal);

  assert.deepEqual(refs.read(outputs), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
  ]);
});

test('a refresh whose last position is before min_valid reads its inputs in full, as the history that would show a change may be gone', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // A row removed with no history row stands in for a removal whose history
  // the retention deleted, which moved min_valid past every commit so far.
  refs.change(`DELETE FROM raw_items WHERE id = '2';
    UPDATE _elt_epoch SET min_valid = (SELECT max(number) FROM _elt_commits), expired_by = 'retention';`);

  await refs.refresh(t.signal);

  assert.deepEqual(refs.read(outputs), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
  ]);
});

test('a file of an input with another epoch than the position makes the next refresh read its inputs in full, as its commit numbers start again', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // A row removed with no history row is a change that only a full read
  // finds.
  refs.change(`DELETE FROM raw_items WHERE id = '2';
    UPDATE _elt_epoch SET epoch = 'another';`);

  await refs.refresh(t.signal);

  assert.deepEqual(refs.read(outputs), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
  ]);
});

test('a table of the dataset dropped by hand makes the next refresh compare its inputs and make the table again, with no input changed', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.change('DROP TABLE raw_ref_text');

  await refs.refresh(t.signal);

  assert.deepEqual(refs.read(outputs), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
});

test('the first refresh after an upgrade from an elt whose position did not keep the columns of the rule reads its inputs once, and makes no output again, also of an input that the rule cannot identify now', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.change(
    `UPDATE zukhruf_checkpoints SET version = 2, position = json_remove(position, '$.reads') WHERE position LIKE '%"fingerprint"%'`,
  );
  refs.rule.identified = false;
  refs.rule.identities = 0;

  await refs.pipeline.run();
  const first = { asked: refs.rule.identities, computed: refs.rule.computed };
  await refs.pipeline.run();

  assert.deepEqual(first, { asked: 2, computed: 2 });
  assert.deepEqual(
    { asked: refs.rule.identities, computed: refs.rule.computed },
    first,
  );
});

test('a rule that reads another column makes the next refresh make each output again, with no input changed and the version of the rule the same', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  class Texts extends UniformRule<string, typeof written, readonly string[]> {
    override readonly key = { name: 'id', description: 'The item.' };
    override readonly output = written;
    override readonly batch = 100;
    override readonly concurrency = 1;
    override readonly reads: readonly string[];
    readonly #column: string;

    constructor(column: string) {
      super();
      this.#column = column;
      this.reads = ['id', column];
    }

    override read(row: LoadedRow<string>) {
      return { key: String(row.id), input: String(row[this.#column]) };
    }

    override async madeBy() {
      return 'texts-1';
    }

    override async compute(inputs: readonly string[]) {
      return inputs.map((text) => ({ value: { text } }));
    }
  }
  const { host, connections, destination, items, read } = refsImport(
    scratch.path,
    { notes: false },
  );
  host.items = [{ id: '1', ref: 'a' }];
  const texts = async (column: string) => {
    await new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections,
      derived: [
        new ComputedDataset({
          into: destination,
          name: 'texts',
          description: 'A text of each item.',
          from: [items],
          compute: new Texts(column),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
    return read('SELECT id, text FROM texts');
  };

  assert.deepEqual(
    [await texts('ref'), await texts('id')],
    [[{ id: '1', text: 'a' }], [{ id: '1', text: '1' }]],
  );
});
