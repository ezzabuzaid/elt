import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  PipelineError,
  type Properties,
  Source,
  type SourceMessage,
  StoredRowsRefusedError,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  type SQLiteColumn,
  type SQLiteColumns,
  SQLiteDestination,
  SQLiteSyncHistory,
  asOfSelect,
} from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The upstream of a test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// What one run of the items copy reads, and how it loads it.
interface Run {
  // The fields that the stream has in this run beside its id.
  properties: Properties;
  messages?: readonly SourceMessage[];
  // Whether the source fails before it sends a message, or after its last one.
  fails?: 'before its messages' | 'after its messages';
  // Whether the stream declares that it lists every row.
  listed?: boolean;
  destinationSyncMode?: 'append_dedup' | 'append' | 'overwrite';
  // The columns that the host declares, in place of those of the stream.
  columns?: (columns: SQLiteColumns) => readonly SQLiteColumn[];
}

// Items keyed by id. It checks no record, and it keeps the state that each
// read starts from.
class Items extends Source {
  readonly identity = 'items';
  readonly items: Stream;
  protected readonly catalog: Catalog;
  readonly #run: Run;
  readonly #states: unknown[];

  constructor(run: Run, states: unknown[]) {
    super();
    this.items = new Stream({
      name: 'items',
      jsonSchema: {
        type: 'object',
        description: 'One item.',
        properties: {
          id: { type: 'string', description: 'Id of the item.' },
          ...run.properties,
        },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
      ...(run.listed && { listsEveryRow: true }),
    });
    this.catalog = new Catalog([this.items]);
    this.#run = run;
    this.#states = states;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(
    _configuration: CopyConfiguration,
    state: unknown,
  ) {
    this.#states.push(state);
    if (this.#run.fails === 'before its messages')
      throw new Error('the upstream went away');
    yield* this.#run.messages ?? [];
    yield checkpoint(this.#states.length);
    if (this.#run.fails === 'after its messages')
      throw new Error('the upstream went away');
  }
}

const item = (data: Record<string, unknown>): SourceMessage => ({
  stream: 'items',
  data,
});

const checkpoint = (read: number) => ({
  type: 'STATE' as const,
  stream: 'items',
  state: { read },
});

// The items copy into one file. states holds the state that each run read
// from: null for a read from the start.
class ItemsCopy {
  readonly path: string;
  readonly states: unknown[] = [];

  constructor(directory: string) {
    this.path = join(directory, 'items.sqlite');
  }

  run(run: Run) {
    const source = new Items(run, this.states);
    const destination = withWarehouse(
      new SQLiteDestination({ path: this.path }),
    );
    const { destinationSyncMode = 'append_dedup', columns } = run;
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'items',
          source,
          destination,
          steps: [
            new Copy(
              source.items,
              columns === undefined
                ? destination.table('items')
                : destination.table('items', columns),
              {
                id: 'items',
                syncMode:
                  destinationSyncMode === 'append_dedup'
                    ? 'incremental'
                    : 'full_refresh',
                destinationSyncMode,
              },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  }

  read(sql: string) {
    return storedRows(this.path, sql);
  }

  // A change that a host makes to the file between two runs.
  change(sql: string) {
    using database = open(this.path);
    database.exec(sql);
  }

  // The columns that a table or a view of the file shows.
  columns(name: string) {
    return this.read(`SELECT name FROM pragma_table_info('${name}')`).map(
      ({ name }) => String(name),
    );
  }

  // The rows of the target that commits replaced or removed.
  replaced() {
    const [recorded] = this.read(
      "SELECT history FROM _elt_histories WHERE target = 'raw_items'",
    );
    return this.read(`SELECT * FROM "${String(recorded?.history)}"`);
  }

  // The newest position of the file.
  newest(): string {
    const positions = new SQLiteDestination({ path: this.path }).positions();
    assert.ok(!('expired' in positions), JSON.stringify(positions));
    const position = positions.at(-1);
    if (position === undefined) assert.fail('the file has no position yet');
    return position;
  }

  // The rows a query reads as of a position.
  readAt(position: string, sql: string) {
    const reading = new SQLiteDestination({ path: this.path }).reading(
      position,
    );
    assert.ok(!('expired' in reading), JSON.stringify(reading));
    using _reading = reading;
    return reading.sql
      .prepare(sql)
      .all()
      .map((row) => ({ ...row }));
  }
}

const textOrNull = (description: string) =>
  ({ type: ['string', 'null'], description }) as const;
const title = { title: textOrNull('Its title.') };
const note = { note: textOrNull('Its note.') };
const listOf = (type: 'integer' | 'string') =>
  ({
    type: ['array', 'null'],
    description: 'Its parts.',
    items: { type },
  }) as const;

const fails = (error: unknown) => {
  assert.ok(error instanceof PipelineError, String(error));
  assert.match(String(error.errors[0]), /the upstream went away/);
  return true;
};

test('a column that a stream loses for one run, which fails before it reads, is back with its values in the next run, which sends no row again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: { ...title, ...note },
    messages: [item({ id: 'a', title: 'A', note: 'x' })],
  });

  await assert.rejects(
    copy.run({ properties: title, fails: 'before its messages' }),
    fails,
  );
  const away = copy.columns('items');
  await copy.run({ properties: { ...title, ...note } });

  assert.deepEqual(away, ['id', 'title', 'loaded_at']);
  assert.deepEqual(copy.read('SELECT id, title, note FROM items'), [
    { id: 'a', title: 'A', note: 'x' },
  ]);
  assert.deepEqual(copy.states, [null, { read: 1 }, { read: 1 }]);
});

test('a run without a column leaves it in the raw table alone, NULL in each row that the run sends again and in the history as it was, and the source sends its values when it is back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: { ...title, ...note },
    messages: [
      item({ id: 'a', title: 'A', note: 'x' }),
      item({ id: 'b', title: 'B', note: 'y' }),
    ],
  });

  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'A' })],
  });
  const shown = copy.columns('items');
  const raw = copy.read('SELECT id, title, note FROM raw_items ORDER BY id');
  const replaced = copy
    .replaced()
    .map(({ id, title, note }) => ({ id, title, note }));
  await copy.run({
    properties: { ...title, ...note },
    messages: [item({ id: 'a', title: 'A', note: 'new' })],
  });

  assert.deepEqual(shown, ['id', 'title', 'loaded_at']);
  assert.deepEqual(raw, [
    { id: 'a', title: 'A', note: null },
    { id: 'b', title: 'B', note: 'y' },
  ]);
  assert.deepEqual(replaced, [{ id: 'a', title: 'A', note: 'x' }]);
  assert.deepEqual(copy.read('SELECT id, title, note FROM items ORDER BY id'), [
    { id: 'a', title: 'A', note: 'new' },
    { id: 'b', title: 'B', note: 'y' },
  ]);
});

test('a column that comes back as null upstream is NULL in a row that changed while it was away', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: { ...title, ...note },
    messages: [item({ id: 'a', title: 'A', note: 'x' })],
  });
  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'changed' })],
  });

  await copy.run({
    properties: { ...title, ...note },
    messages: [item({ id: 'a', title: 'changed', note: null })],
  });

  assert.deepEqual(copy.read('SELECT id, title, note FROM items'), [
    { id: 'a', title: 'changed', note: null },
  ]);
});

test('an append copy whose stream loses a column and has it again keeps the values of the old rows, and the rows loaded meanwhile are NULL', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  const destinationSyncMode = 'append';
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' })],
    destinationSyncMode,
  });
  await copy.run({
    properties: {},
    messages: [item({ id: 'b' })],
    destinationSyncMode,
  });

  await copy.run({
    properties: note,
    messages: [item({ id: 'c', note: 'z' })],
    destinationSyncMode,
  });

  assert.deepEqual(copy.read('SELECT id, note FROM items ORDER BY id'), [
    { id: 'a', note: 'x' },
    { id: 'b', note: null },
    { id: 'c', note: 'z' },
  ]);
});

test('a column that comes back as another type is empty in the stored rows, refuses none of them, and reads as it was at the position before it left', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' }), item({ id: 'b', note: null })],
  });
  const before = copy.newest();
  await copy.run({ properties: {} });

  await copy.run({
    properties: {
      note: { type: ['integer', 'null'], description: 'Its note.' },
    },
    messages: [item({ id: 'c', note: 3 })],
  });

  assert.deepEqual(copy.read('SELECT id, note FROM items ORDER BY id'), [
    { id: 'a', note: null },
    { id: 'b', note: null },
    { id: 'c', note: 3 },
  ]);
  assert.deepEqual(
    copy.readAt(before, 'SELECT id, note FROM items ORDER BY id'),
    [
      { id: 'a', note: 'x' },
      { id: 'b', note: null },
    ],
  );
  assert.deepEqual(copy.states, [null, { read: 1 }, { read: 2 }]);
});

const typed = (schema: Properties[string]): Properties => ({
  value: { description: 'Its value.', ...schema },
});
const text = typed({ type: ['string', 'null'] });
const integer = typed({ type: ['integer', 'null'] });
const formatted = (format: 'date' | 'decimal' | 'int64') =>
  typed({ type: ['string', 'null'], format });

void test.each(
  [
    {
      types: 'text that comes back as an exact decimal',
      from: text,
      to: formatted('decimal'),
      loaded: '1.5',
    },
    {
      types: 'text that comes back as a date',
      from: text,
      to: formatted('date'),
      loaded: '2026-01-01',
    },
    {
      types: 'an exact decimal that comes back as text',
      from: formatted('decimal'),
      to: text,
      loaded: '1.5',
    },
  ],
  ({ types, from, to, loaded }) =>
    test(`${types}, which SQLite stores the same way, is empty in a row that no run sends again, and a row sent with the same value has it`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-kept-');
      const copy = new ItemsCopy(scratch.path);
      await copy.run({
        properties: from,
        messages: [
          item({ id: 'a', value: loaded }),
          item({ id: 'b', value: '7' }),
        ],
      });
      const before = copy.newest();
      await copy.run({ properties: {}, messages: [item({ id: 'c' })] });

      await copy.run({
        properties: to,
        messages: [item({ id: 'a', value: loaded })],
      });

      assert.deepEqual(copy.read('SELECT id, value FROM items ORDER BY id'), [
        { id: 'a', value: loaded },
        { id: 'b', value: null },
        { id: 'c', value: null },
      ]);
      assert.deepEqual(
        copy.readAt(before, 'SELECT id, value FROM items ORDER BY id'),
        [
          { id: 'a', value: loaded },
          { id: 'b', value: '7' },
        ],
      );
    }),
);

void test.each(
  [
    {
      types: 'an exact decimal that comes back as one',
      from: formatted('decimal'),
      to: formatted('decimal'),
      loaded: '1.5',
    },
    {
      types: 'an integer that comes back as a 64-bit integer',
      from: integer,
      to: formatted('int64'),
      loaded: 7,
    },
  ],
  ({ types, from, to, loaded }) =>
    test(`${types} has its values, after a run that loaded rows without it`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-kept-');
      const copy = new ItemsCopy(scratch.path);
      await copy.run({
        properties: from,
        messages: [item({ id: 'a', value: loaded })],
      });
      await copy.run({ properties: {}, messages: [item({ id: 'b' })] });

      await copy.run({ properties: to });

      assert.deepEqual(copy.read('SELECT id, value FROM items ORDER BY id'), [
        { id: 'a', value: loaded },
        { id: 'b', value: null },
      ]);
    }),
);

void test.each(
  [
    {
      again: 'as the same list has its values',
      to: listOf('integer'),
      parts: '[1]',
      shape: ['integer[]'],
    },
    {
      again: 'as a list of other items is empty and takes the new shape',
      to: listOf('string'),
      parts: null,
      shape: ['text[]'],
    },
    {
      again: 'as text is empty and has no shape',
      to: textOrNull('Its parts.'),
      parts: null,
      shape: [],
    },
  ],
  ({ again, to, parts, shape }) =>
    test(`a list that a stream loses keeps its shape while it is away, and one that comes back ${again}`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-kept-');
      const copy = new ItemsCopy(scratch.path);
      const shapes = () =>
        copy
          .read(`SELECT "shape" FROM _elt_shapes WHERE "column" = 'parts'`)
          .map(({ shape }) => shape);
      await copy.run({
        properties: { parts: listOf('integer') },
        messages: [item({ id: 'a', parts: [1] })],
      });
      await copy.run({ properties: {} });
      const away = shapes();

      await copy.run({ properties: { parts: to } });

      assert.deepEqual(away, ['integer[]']);
      assert.deepEqual(copy.read('SELECT id, parts FROM items'), [
        { id: 'a', parts },
      ]);
      assert.deepEqual(shapes(), shape);
    }),
);

test('a primary key column that a host stops declaring takes a new row without a value, and the stored rows keep theirs', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  const properties = {
    code: { type: 'integer', description: 'Its code.' },
  } as const;
  await copy.run({
    properties,
    messages: [item({ id: 'a', code: 7 })],
    columns: (c) => [c.text('id'), c.integer('code').primaryKey()],
  });

  await copy.run({
    properties,
    messages: [item({ id: 'b', code: 8 })],
    columns: (c) => [c.text('id')],
  });

  assert.deepEqual(copy.read('SELECT id, code FROM raw_items ORDER BY id'), [
    { id: 'a', code: 7 },
    { id: 'b', code: null },
  ]);
});

test('a column that a stream lost stays with its values when another column changes its type later', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  const size = (type: 'integer' | 'number') => ({
    size: { type, description: 'Its size.' },
  });
  await copy.run({
    properties: { ...size('integer'), ...note },
    messages: [item({ id: 'a', size: 1, note: 'x' })],
  });
  await copy.run({ properties: size('integer') });

  await copy.run({ properties: size('number') });

  assert.deepEqual(
    copy.read('SELECT id, typeof(size) AS type, note FROM raw_items'),
    [{ id: 'a', type: 'real', note: 'x' }],
  );
  assert.deepEqual(copy.columns('items'), ['id', 'size', 'loaded_at']);
});

test('while a stream does not have a column, the reader view, the catalog and a read as of a position list exactly the columns of the stream', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: { ...title, ...note },
    messages: [item({ id: 'a', title: 'A', note: 'x' })],
  });

  await copy.run({ properties: title });

  using database = open(copy.path, { readOnly: true });
  const select = asOfSelect(database, 'items', copy.newest());
  if (typeof select !== 'string') assert.fail(select.expired);
  const shown = ['id', 'title', 'loaded_at'];
  assert.deepEqual(copy.columns('items'), shown);
  assert.deepEqual(
    new Set(
      copy
        .read("SELECT name FROM catalog WHERE name LIKE 'items.%'")
        .map(({ name }) => name),
    ),
    new Set(shown.map((column) => `items.${column}`)),
  );
  assert.deepEqual(
    database
      .prepare(select)
      .columns()
      .map(({ name }) => name),
    shown,
  );
  assert.deepEqual(
    copy
      .readAt(copy.newest(), 'SELECT * FROM items')
      .map((row) => Object.keys(row)),
    [shown],
  );
  assert.ok(copy.columns('raw_items').includes('note'));
});

test('an overwrite whose stream lost a column leaves the old table whole when it fails, and sheds the column when it succeeds', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  const destinationSyncMode = 'overwrite';
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' })],
    destinationSyncMode,
  });

  await assert.rejects(
    copy.run({
      properties: {},
      messages: [item({ id: 'b' })],
      fails: 'after its messages',
      destinationSyncMode,
    }),
    fails,
  );
  const failed = copy.read('SELECT id, note FROM items');
  await copy.run({
    properties: {},
    messages: [item({ id: 'b' })],
    destinationSyncMode,
  });

  assert.deepEqual(failed, [{ id: 'a', note: 'x' }]);
  assert.deepEqual(copy.read('SELECT id FROM items'), [{ id: 'b' }]);
  assert.equal(copy.columns('raw_items').includes('note'), false);
});

test('a row that the first commit of a run replaces while a column is away reads with its old value at the position before, once the column is back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: { ...title, ...note },
    messages: [item({ id: 'a', title: 'A', note: 'x' })],
  });
  const before = copy.newest();
  await copy.run({ properties: title });
  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'changed' })],
  });

  await copy.run({ properties: { ...title, ...note } });

  assert.deepEqual(copy.readAt(before, 'SELECT id, title, note FROM items'), [
    { id: 'a', title: 'A', note: 'x' },
  ]);
  assert.deepEqual(copy.read('SELECT id, title, note FROM items'), [
    { id: 'a', title: 'changed', note: null },
  ]);
});

test('a reload that a run left open starts over when the stream has lost a column since, and none of its rows remain', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' })],
  });
  await assert.rejects(
    copy.run({
      properties: note,
      messages: [
        { type: 'RESET', stream: 'items' },
        item({ id: 'leftover', note: 'y' }),
      ],
      fails: 'after its messages',
    }),
    fails,
  );

  await copy.run({ properties: {}, messages: [item({ id: 'b' })] });

  assert.deepEqual(copy.read('SELECT id FROM items'), [{ id: 'b' }]);
  assert.deepEqual(copy.states, [null, { read: 1 }, null]);
});

test('a column whose type changes while the table has no reader view keeps its values, as a column that never left', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  const size = (type: 'integer' | 'number') => ({
    size: { type, description: 'Its size.' },
  });
  await copy.run({
    properties: size('integer'),
    messages: [item({ id: 'a', size: 1 })],
  });
  copy.change('DROP VIEW items');

  await copy.run({ properties: size('number') });

  assert.deepEqual(copy.read('SELECT id, size FROM items'), [
    { id: 'a', size: 1 },
  ]);
});

test('a column that never left refuses a changed list over its stored values, in the run in which another column comes back', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: { parts: listOf('integer'), ...note },
    messages: [item({ id: 'a', parts: [1], note: 'x' })],
  });
  await copy.run({ properties: { parts: listOf('integer') } });

  await assert.rejects(
    copy.run({ properties: { parts: listOf('string'), ...note } }),
    (error) => {
      assert.ok(error instanceof PipelineError, String(error));
      assert.ok(error.errors[0] instanceof StoredRowsRefusedError);
      assert.match(error.errors[0].message, /column parts is integer\[\]/);
      return true;
    },
  );

  assert.deepEqual(copy.read('SELECT id, parts, note FROM raw_items'), [
    { id: 'a', parts: '[1]', note: 'x' },
  ]);
});

test('a position taken while a column is away reads, once the column is back, the stored value of a row that no run sent meanwhile, and NULL for one that a run sent', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' }), item({ id: 'b', note: 'y' })],
  });
  await copy.run({ properties: {}, messages: [item({ id: 'a' })] });
  const away = copy.newest();

  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'new' }), item({ id: 'b', note: 'new' })],
  });

  assert.deepEqual(
    copy.readAt(away, 'SELECT id, note FROM items ORDER BY id'),
    [
      { id: 'a', note: null },
      { id: 'b', note: 'y' },
    ],
  );
});

test('a stream that starts over while a column is away reloads its rows in place, and the history keeps their values of the column', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' }), item({ id: 'b', note: 'y' })],
  });
  const before = copy.newest();
  await copy.run({ properties: {} });

  await copy.run({
    properties: {},
    messages: [{ type: 'RESET', stream: 'items' }, item({ id: 'a' })],
  });
  await copy.run({ properties: note });

  assert.deepEqual(copy.read('SELECT id, note FROM items'), [
    { id: 'a', note: null },
  ]);
  assert.deepEqual(
    copy.readAt(before, 'SELECT id, note FROM items ORDER BY id'),
    [
      { id: 'a', note: 'x' },
      { id: 'b', note: 'y' },
    ],
  );
});

test('a column that comes back with its name in another case is one column with its values, which readers see under the new name', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: note,
    messages: [item({ id: 'a', note: 'x' })],
  });
  await copy.run({ properties: {} });

  await copy.run({ properties: { Note: textOrNull('Its note.') } });

  assert.deepEqual(copy.columns('items'), ['id', 'Note', 'loaded_at']);
  assert.deepEqual(copy.read('SELECT id, Note FROM items'), [
    { id: 'a', Note: 'x' },
  ]);
  assert.deepEqual(
    copy.columns('raw_items').filter((name) => /^note$/i.test(name)),
    ['Note'],
  );
});

void test.each(
  [
    {
      relation: 'reads no table',
      view: 'SELECT 1 AS one',
      then: 'the stream keeps its columns',
      properties: note,
    },
    {
      relation: 'reads no table',
      view: 'SELECT 1 AS one',
      then: 'the stream loses a column',
      properties: {},
    },
    {
      relation: 'shows a column that the table does not have',
      view: 'SELECT id, 1 AS one FROM raw_items',
      then: 'the stream keeps its columns',
      properties: note,
    },
  ],
  ({ relation, view, then, properties }) =>
    test(`an overwrite refuses a view of the name of its reader view that ${relation}, since no load made it, when ${then}, and leaves it as it was`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-kept-');
      const copy = new ItemsCopy(scratch.path);
      const destinationSyncMode = 'overwrite';
      await copy.run({
        properties: note,
        messages: [item({ id: 'a', note: 'x' })],
        destinationSyncMode,
      });
      copy.change(`DROP VIEW items; CREATE VIEW items AS ${view}`);

      await assert.rejects(
        copy.run({
          properties,
          messages: [item({ id: 'b' })],
          destinationSyncMode,
        }),
        (error) => {
          assert.ok(error instanceof PipelineError, String(error));
          assert.match(String(error.errors[0]), /is not a view of exactly/);
          return true;
        },
      );

      assert.deepEqual(copy.read('SELECT one FROM items'), [{ one: 1 }]);
    }),
);

test('a column that a host adds to the raw table stays, and a row that a load rewrites holds NULL there', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'A' }), item({ id: 'b', title: 'B' })],
  });
  copy.change(
    "ALTER TABLE raw_items ADD COLUMN mine TEXT; UPDATE raw_items SET mine = 'host'",
  );

  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'changed' })],
  });

  assert.deepEqual(
    copy.read('SELECT id, title, mine FROM raw_items ORDER BY id'),
    [
      { id: 'a', title: 'changed', mine: null },
      { id: 'b', title: 'B', mine: 'host' },
    ],
  );
  assert.deepEqual(
    copy.replaced().map(({ id, title, mine }) => ({ id, title, mine })),
    [{ id: 'a', title: 'A', mine: 'host' }],
  );
  assert.deepEqual(copy.columns('items'), ['id', 'title', 'loaded_at']);
});

test('a column of the raw table whose value the engine computes is not a kept column, and the next load makes the table again without it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-kept-');
  const copy = new ItemsCopy(scratch.path);
  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'A' }), item({ id: 'b', title: 'B' })],
  });
  copy.change(
    'ALTER TABLE raw_items ADD COLUMN up TEXT GENERATED ALWAYS AS (upper(title)) VIRTUAL',
  );

  await copy.run({
    properties: title,
    messages: [item({ id: 'a', title: 'changed' })],
  });

  assert.deepEqual(copy.read('SELECT id, title FROM items ORDER BY id'), [
    { id: 'a', title: 'changed' },
    { id: 'b', title: 'B' },
  ]);
  // pragma_table_info leaves a generated column out; pragma_table_xinfo does not.
  assert.deepEqual(
    copy.read(
      "SELECT name FROM pragma_table_xinfo('raw_items') WHERE name = 'up'",
    ),
    [],
  );
});

void test.each(
  [
    {
      shows: 'some of the rows',
      view: "CREATE VIEW items AS SELECT id, title FROM raw_items WHERE title <> 'secret'",
      columns: ['id', 'title'],
    },
    {
      shows: 'fewer columns in the spelling of a load',
      view: 'CREATE VIEW "items" AS SELECT "id", "title" FROM "raw_items"',
      columns: ['id', 'title'],
    },
    {
      shows: "a column of elt's own before loaded_at in the spelling of a load",
      view: 'CREATE VIEW "items" AS SELECT "id", "title", "committed_in", "loaded_at" FROM "raw_items"',
      columns: ['id', 'title', 'committed_in', 'loaded_at'],
    },
  ],
  ({ shows, view, columns }) =>
    test(`a view of the reader view's name that a host made over the raw table, which shows ${shows}, is refused, and nothing is emptied`, async () => {
      await using scratch = await new TemporaryFiles().directory('elt-kept-');
      const copy = new ItemsCopy(scratch.path);
      await copy.run({
        properties: { ...title, ...note },
        messages: [item({ id: 'a', title: 'A', note: 'x' })],
      });
      copy.change(`DROP VIEW items; ${view}`);

      await assert.rejects(
        copy.run({
          properties: {
            ...title,
            note: { type: ['integer', 'null'], description: 'Its note.' },
          },
          messages: [item({ id: 'b', title: 'B', note: 3 })],
        }),
        (error) => {
          assert.ok(error instanceof PipelineError, String(error));
          assert.match(String(error.errors[0]), /is not a view of exactly/);
          return true;
        },
      );

      assert.deepEqual(copy.read('SELECT id, title, note FROM raw_items'), [
        { id: 'a', title: 'A', note: 'x' },
      ]);
      assert.deepEqual(copy.columns('items'), columns);
    }),
);
