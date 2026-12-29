import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

import {
  Claim,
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
  View,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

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
  // Whether the rule can identify an input, as while the disk of a file is there.
  identified = true;
  computed = 0;
  readonly failing = new Set<string>();
  readonly throwing = new Set<string>();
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
    if (inputs.some((input) => this.throwing.has(input)))
      throw new Error('the model is down');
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
      trigger: {
        kind: 'commit',
        tried: new Set(),
        claim: new Claim({ dataset: dataset.name, held: [] }),
        leavesForeignRow: () => {},
      },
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

// A version of the program that fills ref_text with a text of each row of from,
// one input in each call, after onInput, which can fail the call, stop the run
// or do what another program does meanwhile.
type Version = {
  readonly name: string;
  readonly column?: 'ref' | 'other';
  readonly from?: 'items' | 'others' | 'seen';
  readonly description?: string;
  readonly onInput?: (
    input: string,
  ) => Promise<{ readonly gone: true } | undefined>;
};

// Runs a version once, with the ids of its rows, on the file of directory, and
// gives how it ended, the texts it left and how many inputs it computed.
async function program(
  directory: string,
  {
    name,
    column = 'ref',
    from = 'items',
    description = 'A text of each row.',
    onInput = async () => undefined,
  }: Version,
  {
    ids = ['a', 'b', 'c'],
    signal,
    clear = false,
  }: {
    readonly ids?: readonly string[];
    readonly signal?: AbortSignal;
    readonly clear?: boolean;
  } = {},
) {
  let computed = 0;
  class Texts extends UniformRule<string, typeof written, readonly string[]> {
    override readonly key = { name: 'id', description: 'The row.' };
    override readonly output = written;
    override readonly batch = 1;
    override readonly concurrency = 1;
    override readonly reads = ['id', column];

    override read(row: LoadedRow<string>) {
      return { key: String(row.id), input: String(row[column]) };
    }

    override async madeBy() {
      return name;
    }

    override async compute(inputs: readonly string[]) {
      const results = [];
      for (const input of inputs) {
        computed += 1;
        results.push(
          (await onInput(input)) ?? { value: { text: `${name} ${input}` } },
        );
      }
      return results;
    }
  }
  const stream = (of: string) =>
    ({
      description: 'Rows with two refs.',
      jsonSchema: {
        type: 'object',
        description: 'A row.',
        properties: {
          id: { type: 'string', description: 'Row id.' },
          ref: { type: 'string', description: 'A ref.' },
          other: { type: 'string', description: 'Another ref.' },
        },
        required: ['id', 'ref', 'other'],
      },
      primaryKey: ['id'],
      snapshot: () =>
        ids.map((id) => ({ id, ref: `${id} of ${of}`, other: `other ${id}` })),
    }) as const;
  const source = new IterableSource({
    identity: 'rows',
    streams: { items: stream('items'), others: stream('others') },
  });
  const into = withWarehouse(
    new SQLiteDestination({ path: join(directory, 'data.sqlite') }),
  );
  const relations = {
    items: into.table('items'),
    others: into.table('others'),
    seen: new View({
      into,
      name: 'seen',
      description: 'Each item.',
      columns: { id: 'Item id.', ref: 'Its ref.' },
      sql: 'SELECT id, ref FROM items',
    }),
  };
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'rows',
        source,
        destination: into,
        steps: [
          new Copy(source.streams.items, relations.items),
          new Copy(source.streams.others, relations.others),
        ],
      }),
    ],
    derived: [
      relations.seen,
      new ComputedDataset({
        into,
        name: 'ref_text',
        description,
        from: [relations[from]],
        compute: new Texts(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const [ended] = await Promise.allSettled([
    clear ? pipeline.clear() : pipeline.run({ signal }),
  ]);
  using database = open(into.path, { readOnly: true });
  return {
    ended: ended.status,
    texts: database
      .prepare('SELECT text FROM ref_text ORDER BY id')
      .all()
      .map(({ text }) => text),
    computed,
  };
}

const failsAfterFirstCall = () => {
  let calls = 0;
  return async () => {
    calls += 1;
    if (calls > 1) throw new Error('the update fails');
    return undefined;
  };
};

const own = ['v1 a of items', 'v1 b of items', 'v1 c of items'];

void test.each(
  [
    [
      'of another version of the rule fails after its first batch',
      { name: 'v2', onInput: failsAfterFirstCall() },
      ['v2 a of items', 'v1 b of items', 'v1 c of items'],
    ],
    [
      'that reads another column fails after its first batch',
      { name: 'v1', column: 'other', onInput: failsAfterFirstCall() },
      ['v1 other a', 'v1 b of items', 'v1 c of items'],
    ],
    [
      'that reads another table fails after its first batch',
      { name: 'v1', from: 'others', onInput: failsAfterFirstCall() },
      ['v1 a of others', 'v1 b of items', 'v1 c of items'],
    ],
    [
      'with another description fails after its first batch',
      { name: 'v2', description: 'Another.', onInput: failsAfterFirstCall() },
      ['v2 a of items', 'v1 b of items', 'v1 c of items'],
    ],
    [
      'with another description succeeds',
      { name: 'v2', description: 'Another.' },
      ['v2 a of items', 'v2 b of items', 'v2 c of items'],
    ],
    [
      'that reads a view fails after its first batch',
      { name: 'v2', from: 'seen', onInput: failsAfterFirstCall() },
      ['v2 a of items', 'v1 b of items', 'v1 c of items'],
    ],
    [
      'that reads a view succeeds',
      { name: 'v2', from: 'seen' },
      ['v2 a of items', 'v2 b of items', 'v2 c of items'],
    ],
  ] as const satisfies readonly (readonly [
    string,
    Version,
    readonly string[],
  ])[],
  ([update, version, left]) =>
    test(`after an update ${update}, the program before it makes each output that the update wrote again, with no input changed, and then none`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-unchanged-',
      );
      await program(scratch.path, { name: 'v1' });
      const updated = await program(scratch.path, version);

      const back = await program(scratch.path, { name: 'v1' });
      const again = await program(scratch.path, { name: 'v1' });

      assert.deepEqual(updated.texts, left);
      assert.deepEqual(
        [back, again],
        [
          {
            ended: 'fulfilled',
            texts: own,
            computed: left.filter((text) => !own.includes(text)).length,
          },
          { ended: 'fulfilled', texts: own, computed: 0 },
        ],
      );
    }),
);

test('after an update that its signal stopped, the program before it makes each output that the update wrote again, with no input changed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  await program(scratch.path, { name: 'v1' });
  const stop = new AbortController();
  const stopped = await program(
    scratch.path,
    {
      name: 'v2',
      onInput: async (input) => {
        if (input.startsWith('b')) stop.abort();
        return undefined;
      },
    },
    { signal: stop.signal },
  );

  const back = await program(scratch.path, { name: 'v1' });

  assert.equal(stopped.texts[0], 'v2 a of items');
  assert.deepEqual(back.texts, own);
});

test('after another program cleared the dataset, the next run makes each output again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  await program(scratch.path, { name: 'v1' });
  const cleared = await program(
    scratch.path,
    { name: 'v2', from: 'seen' },
    { clear: true },
  );

  const back = await program(scratch.path, { name: 'v1' });

  assert.deepEqual(cleared.texts, []);
  assert.deepEqual(back, { ended: 'fulfilled', texts: own, computed: 3 });
});

test('a refresh whose load another program closed keeps no position, so the next run makes each output that the other program wrote again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  await program(scratch.path, { name: 'v1' }, { ids: ['a', 'b'] });
  let left: readonly unknown[] = [];
  // The other program runs whole while this one computes its last input, which
  // then gives no row, so no write of this one meets its closed load.
  await program(scratch.path, {
    name: 'v1',
    onInput: async (input) => {
      if (left.length > 0 || !input.startsWith('c')) return undefined;
      left = (await program(scratch.path, { name: 'v2', from: 'seen' })).texts;
      return { gone: true };
    },
  });

  const back = await program(scratch.path, { name: 'v1' });

  assert.deepEqual(left, ['v2 a of items', 'v2 b of items', 'v2 c of items']);
  assert.deepEqual(back.texts, own);
});

test('an input that is gone when the program before a failed update computes it does not keep the output of the update for good', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  await program(scratch.path, { name: 'v1' });
  await program(scratch.path, { name: 'v2', onInput: failsAfterFirstCall() });
  const gone = await program(scratch.path, {
    name: 'v1',
    onInput: async (input) =>
      input.startsWith('a') ? { gone: true } : undefined,
  });

  const back = await program(scratch.path, { name: 'v1' });
  const again = await program(scratch.path, { name: 'v1' });

  assert.equal(gone.texts[0], 'v2 a of items');
  assert.deepEqual(
    [back, again],
    [
      { ended: 'fulfilled', texts: own, computed: 1 },
      { ended: 'fulfilled', texts: own, computed: 0 },
    ],
  );
});

test('an input that is gone at each run and has no output does not make the next run compute it again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const version: Version = {
    name: 'v1',
    onInput: async (input) =>
      input.startsWith('a') ? { gone: true } : undefined,
  };
  const first = await program(scratch.path, version);

  const again = await program(scratch.path, version);

  assert.deepEqual(
    [first, again],
    [
      { ended: 'fulfilled', texts: own.slice(1), computed: 3 },
      { ended: 'fulfilled', texts: own.slice(1), computed: 0 },
    ],
  );
});

test('an input that the rule cannot identify now keeps its output after a refresh of the same rule failed, and not the output that a failed refresh of another rule wrote', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.rule.batch = 1;
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  // Another rule makes a again and fails at b.
  refs.rule.version = 'refs-2';
  refs.rule.throwing.add('b');
  await assert.rejects(refs.pipeline.run(), /the model is down/);
  const other = refs.read(outputs);
  refs.rule.version = 'refs-1';
  refs.rule.identified = false;
  refs.rule.throwing.clear();
  await refs.pipeline.run();
  const back = refs.read(outputs);
  // The same rule fails at the new c.
  refs.host.items = [...refs.host.items, { id: '3', ref: 'c' }];
  refs.rule.throwing.add('c');
  await assert.rejects(refs.pipeline.run(), /the model is down/);
  refs.rule.throwing.clear();
  refs.rule.computed = 0;

  await refs.pipeline.run();

  assert.deepEqual(other, [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
  assert.deepEqual(back, [
    { ref: 'a', rule: 'the rule itself', text: 'a @ refs-1' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
  assert.deepEqual(
    { computed: refs.rule.computed, outputs: refs.read(outputs) },
    {
      computed: 1,
      outputs: [
        ...back,
        { ref: 'c', rule: 'the rule itself', text: 'c @ refs-1' },
      ],
    },
  );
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

test('after an upgrade from an elt whose position kept only the rule of its columns, no refresh makes an output again while the rule cannot identify its input, and each one compares the inputs until it can', async () => {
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
  const first = refs.rule.identities;
  await refs.pipeline.run();
  const second = refs.rule.identities;
  refs.rule.identified = true;
  await refs.pipeline.run();
  const settled = refs.rule.identities;
  await refs.pipeline.run();

  assert.ok(second > first, 'the second run compared no input');
  assert.equal(refs.rule.identities, settled);
  assert.equal(refs.rule.computed, 2);
});

test('after the file got another epoch, as a restored store does, an output stays while the rule cannot identify its input, and is not made again when it can', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  const made = refs.read(outputs);
  refs.change(`UPDATE "_elt_epoch" SET "epoch" = 'restored'`);
  refs.rule.identified = false;
  refs.rule.failing.add('a').add('b');
  await refs.pipeline.run();
  const away = refs.read(outputs);
  refs.rule.identified = true;
  refs.rule.failing.clear();
  await refs.pipeline.run();
  const settled = refs.rule.identities;

  await refs.pipeline.run();

  assert.deepEqual(away, made);
  assert.deepEqual(refs.read(outputs), made);
  assert.equal(refs.rule.computed, 2);
  assert.equal(refs.rule.identities, settled);
});

test('after an upgrade from an elt whose position kept no mark of the outputs, an output that a failed update wrote stays only while the rule cannot identify its input', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-unchanged-');
  const refs = refsImport(scratch.path, { notes: false });
  refs.rule.batch = 1;
  refs.host.items = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
  ];
  await refs.pipeline.run();
  refs.rule.version = 'refs-2';
  refs.rule.throwing.add('b');
  await assert.rejects(refs.pipeline.run(), /the model is down/);
  refs.change(
    `UPDATE zukhruf_checkpoints SET version = 3 WHERE position LIKE '%"fingerprint"%'`,
  );
  refs.rule.version = 'refs-1';
  refs.rule.throwing.clear();
  refs.rule.identified = false;
  await refs.pipeline.run();
  const unidentified = refs.read(outputs);
  refs.rule.identified = true;

  await refs.pipeline.run();

  assert.deepEqual(unidentified, [
    { ref: 'a', rule: 'refs-2', text: 'a @ refs-2' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
  assert.deepEqual(refs.read(outputs), [
    { ref: 'a', rule: 'refs-1', text: 'a @ refs-1' },
    { ref: 'b', rule: 'refs-1', text: 'b @ refs-1' },
  ]);
});

void test.each(
  [
    ['identifies each input', true],
    ['never identifies an input', false],
  ] as const,
  ([identifies, identified]) =>
    test(`the first refresh after an upgrade from an elt whose position kept no mark of the outputs reads the inputs of a rule that ${identifies} once, and makes no output again`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-unchanged-',
      );
      const refs = refsImport(scratch.path, { notes: false });
      refs.host.items = [
        { id: '1', ref: 'a' },
        { id: '2', ref: 'b' },
      ];
      refs.rule.identified = identified;
      await refs.pipeline.run();
      refs.change(
        `UPDATE zukhruf_checkpoints SET version = 3 WHERE position LIKE '%"fingerprint"%'`,
      );
      refs.rule.identities = 0;

      await refs.pipeline.run();
      await refs.pipeline.run();

      assert.deepEqual(
        { asked: refs.rule.identities, computed: refs.rule.computed },
        { asked: 2, computed: 2 },
      );
    }),
);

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
