import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { SchemaDriftError } from '@zukhruf/schema-drift';
import { SqliteDeclaration } from '@zukhruf/schema-drift/sqlite';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Claim,
  Connection,
  Copy,
  FileContent,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type RuleColumns,
  Source,
  type SourceMessage,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDerivedStatus,
  SQLiteDestination,
  SQLiteSyncHistory,
  View,
  catalog,
  installSQLiteCatalog,
  publishSQLiteViews,
  warehouse,
} from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

const notes = new Stream({
  name: 'notes',
  jsonSchema: {
    type: 'object',
    description: 'A note.',
    properties: { id: { type: 'string', description: 'Note id.' } },
    required: ['id'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['incremental'],
  sourceDefinedCursor: true,
});

// Reads its ids in order, each note followed by a STATE.
class Notes extends Source {
  readonly identity = 'notes';
  protected readonly catalog = new Catalog([notes]);
  readonly #ids: readonly string[];

  constructor(ids: readonly string[]) {
    super();
    this.#ids = ids;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(): AsyncGenerator<SourceMessage> {
    for (const [index, id] of this.#ids.entries()) {
      yield { stream: 'notes', data: { id } };
      yield { type: 'STATE', stream: 'notes', state: { read: index + 1 } };
    }
  }
}

// A pipeline of one incremental copy of ids into the destination's file,
// which keeps its sync history.
function notesPipeline(destination: SQLiteDestination, ids: readonly string[]) {
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'notes',
        source: new Notes(ids),
        destination,
        steps: [
          new Copy(notes, destination.table('notes'), {
            id: 'notes',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

const objects = (path: string) =>
  storedRows(path, 'SELECT name FROM sqlite_schema ORDER BY name');

const refusal = (work: Promise<unknown>) =>
  work.then(
    () => assert.fail('the call succeeded'),
    (error: unknown) => error,
  );

test('a pass into a file where the host applied nothing fails with SchemaDriftError of the failure type config, which names each object of the warehouse as missing, makes no object in the file, and loads once the host applies the warehouse', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const destination = new SQLiteDestination({
    path: join(scratch.path, 'data.sqlite'),
  });

  const refused = await refusal(notesPipeline(destination, ['a']).run());
  const made = objects(destination.path);
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  await notesPipeline(destination, ['a']).run();

  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.equal(destination.failureType(refused), 'config');
  assert.deepEqual(refused.objects, [
    { name: '_elt_epoch', kind: 'table', drift: 'missing' },
    { name: '_elt_loads', kind: 'table', drift: 'missing' },
    { name: '_elt_commits', kind: 'table', drift: 'missing' },
    { name: '_elt_commits_load', kind: 'index', drift: 'missing' },
    { name: '_elt_writers', kind: 'table', drift: 'missing' },
    { name: '_elt_reloads', kind: 'table', drift: 'missing' },
    { name: '_elt_shapes', kind: 'table', drift: 'missing' },
    { name: '_elt_files', kind: 'table', drift: 'missing' },
    { name: '_elt_histories', kind: 'table', drift: 'missing' },
    { name: '_elt_descriptions', kind: 'table', drift: 'missing' },
    { name: 'catalog', kind: 'view', drift: 'missing' },
    { name: '_elt_sync_attempts', kind: 'table', drift: 'missing' },
    { name: '_elt_sync_attempts_connector', kind: 'index', drift: 'missing' },
    { name: '_elt_extraction_coverage', kind: 'table', drift: 'missing' },
    { name: '_elt_stream_upstreams', kind: 'table', drift: 'missing' },
    { name: '_elt_connection_streams', kind: 'table', drift: 'missing' },
    { name: '_elt_derived_status', kind: 'table', drift: 'missing' },
    { name: '_elt_derived_lineage', kind: 'table', drift: 'missing' },
    { name: 'sync_attempts', kind: 'view', drift: 'missing' },
    { name: 'extraction_coverage', kind: 'view', drift: 'missing' },
    { name: 'sync_status', kind: 'view', drift: 'missing' },
    { name: 'stream_status', kind: 'view', drift: 'missing' },
    { name: 'derived_status', kind: 'view', drift: 'missing' },
  ]);
  assert.deepEqual(made, []);
  assert.deepEqual(storedRows(destination.path, 'SELECT id FROM notes'), [
    { id: 'a' },
  ]);
});

test('a loaded file of a version without the table of the shapes refuses each load until the host applies the warehouse again, which keeps the rows and the sync history', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  await notesPipeline(destination, ['a']).run();
  {
    using database = open(destination.path);
    new SqliteDeclaration(
      warehouse.statements.filter(
        (statement) => !statement.startsWith('CREATE TABLE "_elt_shapes"'),
      ),
      { name: '@eltjs/elt-sqlite/warehouse' },
    ).apply(database, { rows: 'keep' });
  }

  const refused = await refusal(notesPipeline(destination, ['b']).run());
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  const kept = [
    storedRows(destination.path, 'SELECT id FROM notes'),
    storedRows(destination.path, 'SELECT status FROM sync_attempts'),
  ];
  await notesPipeline(destination, ['b']).run();

  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.deepEqual(refused.objects, [
    { name: '_elt_shapes', kind: 'table', drift: 'missing' },
  ]);
  assert.deepEqual(kept, [[{ id: 'a' }], [{ status: 'succeeded' }]]);
  assert.deepEqual(
    storedRows(destination.path, 'SELECT id FROM notes ORDER BY id'),
    [{ id: 'a' }, { id: 'b' }],
  );
});

// Each way into the file that only checks the warehouse, and how it is
// called on the destination; directory is a folder of the test.
const entries = [
  {
    entry: 'a load',
    call: (destination: SQLiteDestination) =>
      destination.load({ clock: globalThis, connection: 'notes' }),
  },
  {
    entry: 'the file storage',
    call: async (destination: SQLiteDestination, directory: string) => {
      const file = join(directory, 'note.txt');
      await writeFile(file, 'a note');
      await using files = destination.files();
      return await files.save(
        'notes',
        new FileContent(file),
        new AbortController().signal,
      );
    },
  },
  {
    entry: 'the install of the catalog',
    call: async (destination: SQLiteDestination) =>
      installSQLiteCatalog({ path: destination.path }),
  },
  {
    entry: 'the derived status of a dataset',
    call: async (destination: SQLiteDestination) => {
      using database = open(destination.path);
      return new SQLiteDerivedStatus(
        database,
        'lengths',
        'view',
        globalThis,
        new Claim({ dataset: 'lengths', held: [] }),
      );
    },
  },
] as const;

void test.each(entries, ({ entry, call }) =>
  test(`${entry} refuses a file where the host applied nothing with SchemaDriftError, and makes no object in it`, async () => {
    await using scratch = await new TemporaryFiles().directory(
      'elt-warehouse-',
    );
    const destination = new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    });

    const refused = await refusal(call(destination, scratch.path));

    assert.ok(refused instanceof SchemaDriftError, String(refused));
    assert.deepEqual(objects(destination.path), []);
  }),
);

void test.each(
  [
    { entry: entries[0], dropped: { name: '_elt_writers', kind: 'table' } },
    { entry: entries[1], dropped: { name: '_elt_files', kind: 'table' } },
    { entry: entries[2], dropped: { name: 'catalog', kind: 'view' } },
    {
      entry: entries[3],
      dropped: { name: '_elt_derived_status', kind: 'table' },
    },
  ],
  ({ entry: { entry, call }, dropped }) =>
    test(`${entry} refuses a file whose ${dropped.kind} ${dropped.name} is missing with SchemaDriftError naming it, and does not make it`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-warehouse-',
      );
      const destination = new SQLiteDestination({
        path: join(scratch.path, 'data.sqlite'),
      });
      {
        using database = open(destination.path);
        warehouse.apply(database, { rows: 'keep' });
        // An object that a person dropped by hand after the apply.
        database.exec(`DROP ${dropped.kind.toUpperCase()} "${dropped.name}"`);
      }

      const refused = await refusal(call(destination, scratch.path));

      assert.ok(refused instanceof SchemaDriftError, String(refused));
      assert.deepEqual(refused.objects, [{ ...dropped, drift: 'missing' }]);
      assert.deepEqual(
        storedRows(
          destination.path,
          `SELECT name FROM sqlite_schema WHERE name = '${dropped.name}'`,
        ),
        [],
      );
    }),
);

test('a file whose _elt_epoch an older version made without expired_by makes a pass fail with SchemaDriftError naming it stale, and the host apply with rows keep rebuilds it, keeps its epoch, and a pass then loads', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const destination = new SQLiteDestination({
    path: join(scratch.path, 'data.sqlite'),
  });
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  await notesPipeline(destination, ['a']).run();
  const [epoch] = storedRows(destination.path, 'SELECT epoch FROM _elt_epoch');
  {
    // The table as an older version made it, with its row.
    using database = open(destination.path);
    database.exec(`ALTER TABLE "_elt_epoch" RENAME TO "_elt_epoch_new";
      CREATE TABLE "_elt_epoch" ("id" INTEGER PRIMARY KEY CHECK ("id" = 1), "epoch" TEXT NOT NULL, "min_valid" INTEGER NOT NULL DEFAULT 0) STRICT;
      INSERT INTO "_elt_epoch" ("id", "epoch", "min_valid") SELECT "id", "epoch", "min_valid" FROM "_elt_epoch_new";
      DROP TABLE "_elt_epoch_new";`);
  }

  const refused = await refusal(notesPipeline(destination, ['a', 'b']).run());
  const refusedLoad = await refusal(
    destination.load({ clock: globalThis, connection: 'notes' }),
  );
  {
    using database = open(destination.path);
    warehouse.apply(database, { rows: 'keep' });
  }
  await notesPipeline(destination, ['a', 'b']).run();

  assert.ok(refused instanceof SchemaDriftError, String(refused));
  assert.equal(destination.failureType(refused), 'config');
  assert.deepEqual(refused.objects, [
    { name: '_elt_epoch', kind: 'table', drift: 'stale' },
  ]);
  assert.ok(refusedLoad instanceof SchemaDriftError, String(refusedLoad));
  assert.deepEqual(refusedLoad.objects, refused.objects);
  assert.deepEqual(
    storedRows(destination.path, 'SELECT epoch, expired_by FROM _elt_epoch'),
    [{ ...epoch, expired_by: null }],
  );
  assert.deepEqual(
    storedRows(destination.path, 'SELECT id FROM notes ORDER BY id'),
    [{ id: 'a' }, { id: 'b' }],
  );
});

test('a file where the host applied only the catalog takes a published view, lists it with its column in the catalog, and holds no object of the rest of the warehouse', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const path = join(scratch.path, 'settings.sqlite');
  {
    using database = open(path);
    catalog.apply(database, { rows: 'keep' });
    publishSQLiteViews(database, {
      views: [
        {
          name: 'answers',
          description: 'The answer.',
          columns: { answer: 'The number.' },
          query: 'SELECT 42 AS answer',
        },
      ],
    });
  }

  installSQLiteCatalog({ path });

  assert.deepEqual(
    storedRows(
      path,
      `SELECT kind, name, description FROM catalog WHERE name IN ('answers', 'answers.answer')`,
    ),
    [
      { kind: 'view', name: 'answers', description: 'The answer.' },
      { kind: 'column', name: 'answers.answer', description: 'The number.' },
    ],
  );
  // The ledger of @zukhruf/schema-drift is not an object of the warehouse.
  assert.deepEqual(
    storedRows(
      path,
      `SELECT name FROM sqlite_schema WHERE name <> 'zukhruf_schema_drift' ORDER BY name`,
    ),
    [
      { name: '_elt_descriptions' },
      { name: 'answers' },
      { name: 'catalog' },
      { name: 'sqlite_autoindex__elt_descriptions_1' },
    ],
  );
});

const answers = {
  name: 'answers',
  description: 'The answer.',
  columns: { answer: 'The number.' },
  query: 'SELECT 42 AS answer',
};

// The schema and the descriptions of a file, to compare before and after.
function storedFile(path: string) {
  return {
    schema: storedRows(
      path,
      'SELECT name, sql FROM sqlite_schema ORDER BY name',
    ),
    descriptions: storedRows(
      path,
      'SELECT * FROM _elt_descriptions ORDER BY relation, "column"',
    ),
  };
}

test('a publication that changes nothing succeeds while another connection holds the write lock of the file, and leaves it as it was', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const path = join(scratch.path, 'settings.sqlite');
  {
    using database = open(path);
    catalog.apply(database, { rows: 'keep' });
    publishSQLiteViews(database, { views: [answers] });
  }
  const before = storedFile(path);

  {
    using holder = open(path);
    holder.exec('BEGIN EXCLUSIVE');
    // No wait for the lock: a publication that asks for it fails at once.
    using database = open(path, { timeout: 0 });
    publishSQLiteViews(database, { views: [answers] });
  }

  assert.deepEqual(storedFile(path), before);
});

test('an install of the catalog that changes nothing succeeds while another connection holds the write lock of the file, and leaves it as it was', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const path = join(scratch.path, 'settings.sqlite');
  {
    using database = open(path);
    catalog.apply(database, { rows: 'keep' });
  }
  installSQLiteCatalog({ path });
  const before = storedFile(path);

  {
    using holder = open(path);
    holder.exec('BEGIN EXCLUSIVE');
    installSQLiteCatalog({ path });
  }

  assert.deepEqual(storedFile(path), before);
});

test('a publication that changes only the descriptions of a view writes them to the catalog', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const path = join(scratch.path, 'settings.sqlite');
  using database = open(path);
  catalog.apply(database, { rows: 'keep' });
  publishSQLiteViews(database, { views: [answers] });

  publishSQLiteViews(database, {
    views: [
      {
        ...answers,
        description: 'The answer to everything.',
        columns: { answer: 'Forty-two.' },
      },
    ],
  });

  assert.deepEqual(
    storedRows(
      path,
      `SELECT kind, name, description FROM catalog WHERE name IN ('answers', 'answers.answer')`,
    ),
    [
      {
        kind: 'view',
        name: 'answers',
        description: 'The answer to everything.',
      },
      { kind: 'column', name: 'answers.answer', description: 'Forty-two.' },
    ],
  );
});

// Each note's text in capitals.
class Shout extends UniformRule<string, RuleColumns, readonly ['id', 'text']> {
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output = {
    loud: { description: 'The text in capitals.', type: 'text' },
  } as const;
  readonly batch = 1;
  readonly concurrency = 1;
  readonly reads = ['id', 'text'] as const;

  read(row: LoadedRow<'id' | 'text'>) {
    return { key: String(row.id), input: String(row.text) };
  }

  async madeBy() {
    return 'shout-v1';
  }

  async compute(inputs: readonly string[]) {
    return inputs.map((text) => ({ value: { loud: text.toUpperCase() } }));
  }
}

test('the ledger of @zukhruf/schema-drift names only the warehouse and the checkpoint store after passes that load a stream, evolve its table, publish a view and refresh a computed dataset', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-warehouse-');
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  const pass = (properties: Readonly<Record<string, object>>) => {
    const source = new IterableSource({
      identity: 'notes',
      streams: {
        notes: {
          description: 'The notes of the test.',
          jsonSchema: {
            type: 'object',
            description: 'A note.',
            properties: {
              id: { type: 'string', description: 'Note id.' },
              ...properties,
            },
            required: ['id'],
          },
          primaryKey: ['id'],
          snapshot: () => [{ id: 'a', text: 'hello' }],
        },
      },
    });
    const target = destination.table('notes');
    return new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [
            new Copy(source.streams.notes, target, {
              id: 'notes',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      derived: [
        new View({
          into: destination,
          name: 'note_ids',
          description: 'The id of each note.',
          columns: { id: 'Note id.' },
          sql: 'SELECT id FROM notes',
        }),
        new ComputedDataset({
          into: destination,
          name: 'loud_notes',
          description: 'Each note in capitals.',
          from: [target],
          compute: new Shout(),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  };

  await pass({ text: { type: 'string', description: 'Note text.' } });
  await pass({
    text: { type: 'string', description: 'Note text.' },
    title: { type: 'string', description: 'Note title.' },
  });

  assert.deepEqual(
    storedRows(destination.path, 'SELECT id, text, title FROM notes'),
    [{ id: 'a', text: 'hello', title: null }],
  );
  assert.deepEqual(
    storedRows(destination.path, 'SELECT id, loud FROM loud_notes'),
    [{ id: 'a', loud: 'HELLO' }],
  );
  assert.deepEqual(
    storedRows(
      destination.path,
      'SELECT DISTINCT owner FROM zukhruf_schema_drift ORDER BY owner',
    ),
    [
      { owner: '@eltjs/elt-sqlite/warehouse' },
      { owner: '@zukhruf/checkpoint/sqlite' },
    ],
  );
});
