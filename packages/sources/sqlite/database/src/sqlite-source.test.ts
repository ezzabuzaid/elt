import assert from 'node:assert/strict';
import { readFile, readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointStore,
  ConsumerGroup,
  type Format,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { quoteIdentifier as quoted } from '@zukhruf/sql/sqlite';
import { open } from '@zukhruf/sqlite-open';
import * as fc from 'fast-check';

import {
  Connection,
  Copy,
  CopyConfiguration,
  Pipeline,
  type ResumedPartition,
  StreamStatus,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

import { SQLiteSource } from './sqlite-source.ts';

type StoredClass = 'integer' | 'real' | 'text' | 'blob';

type GeneratedColumn = {
  readonly name: string;
  readonly declaredType: string;
  readonly notNull: boolean;
};

type Cell = null | bigint | number | string | Uint8Array;

type GeneratedTable = {
  readonly journal: 'delete' | 'wal';
  readonly columns: readonly GeneratedColumn[];
  readonly generated: {
    readonly of: string;
    readonly declaredType: string;
    readonly storage: 'VIRTUAL' | 'STORED';
  } | null;
  readonly rows: readonly (readonly Cell[])[];
};

// Declared types, each with the class a column of it loads as while it holds
// no value: its affinity by SQLite's rules (datatype3, 3.1), NUMERIC as a
// real. Written out, not computed, so a wrong rule or a wrong rule order in
// the source cannot pass by agreeing with a copy here. It includes the names
// apps give dates and flags, whose columns hold text in real files, and names
// that match two rules, which the first rule decides.
const emptyColumnClass: Readonly<Record<string, StoredClass>> = {
  '': 'blob',
  INTEGER: 'integer',
  BIGINT: 'integer',
  'UNSIGNED BIG INT': 'integer',
  'FLOATING POINT': 'integer',
  CHARINT: 'integer',
  TEXT: 'text',
  'VARCHAR(5)': 'text',
  BLOBTEXT: 'text',
  REAL: 'real',
  'DOUBLE PRECISION': 'real',
  BLOB: 'blob',
  NUMERIC: 'real',
  'DECIMAL(10,2)': 'real',
  DATETIME: 'real',
  BOOLEAN: 'real',
};
const declaredTypes = Object.keys(emptyColumnClass);

// Names that collide with the sibling a mixed column adds (a_type), that
// differ only in case, which SQLite treats as one name, and that need quotes
// in SQL and a new name in the destination.
const columnNames = ['a', 'B', 'a_type', 'a_type_1', 'b_type', 'two words'];

const value = (notNull: boolean): fc.Arbitrary<Cell> =>
  fc.oneof(
    ...(notNull ? [] : [fc.constant(null)]),
    fc.constantFrom(-0, 0, 2n ** 53n, 2n ** 53n + 1n, -(2n ** 53n) - 1n),
    fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n }),
    fc.double({ noNaN: true, noDefaultInfinity: true }),
    fc.string({ unit: 'binary', maxLength: 8 }),
    fc.uint8Array({ maxLength: 8 }),
  );

const generatedTable: fc.Arbitrary<GeneratedTable> = fc
  .uniqueArray(fc.constantFrom(...columnNames), {
    minLength: 1,
    maxLength: 4,
    selector: (name) => name.toLowerCase(),
  })
  .chain((names) =>
    fc
      .tuple(
        ...names.map((name) =>
          fc.record({
            name: fc.constant(name),
            declaredType: fc.constantFrom(...declaredTypes),
            notNull: fc.boolean(),
          }),
        ),
      )
      .chain((columns) =>
        fc.record({
          journal: fc.constantFrom('delete' as const, 'wal' as const),
          columns: fc.constant(columns),
          generated: fc.option(
            fc.record({
              of: fc.constantFrom(...names),
              declaredType: fc.constantFrom(...declaredTypes),
              storage: fc.constantFrom('VIRTUAL' as const, 'STORED' as const),
            }),
          ),
          // A keyless table can hold one row twice; the copies are rows.
          rows: fc
            .array(fc.tuple(...columns.map(({ notNull }) => value(notNull))), {
              maxLength: 6,
            })
            .chain((rows) =>
              fc.subarray(rows).map((twice) => [...rows, ...twice]),
            ),
        }),
      ),
  );

// Writes the table as an app would, through SQLite, so affinity converts
// what it converts: the file, not the generator, says what each cell holds.
// The writer stays open, as a running app's does, so a WAL file keeps its
// newest pages in the WAL, unflushed, while the source reads.
function writeUpstream(path: string, table: GeneratedTable) {
  const upstream = open(path);
  upstream.exec(`PRAGMA journal_mode = ${table.journal}`);
  const columns = table.columns.map(
    ({ name, declaredType, notNull }) =>
      `${quoted(name)} ${declaredType}${notNull ? ' NOT NULL' : ''}`,
  );
  if (table.generated !== null)
    columns.push(
      `"g" ${table.generated.declaredType} GENERATED ALWAYS AS (${quoted(table.generated.of)}) ${table.generated.storage}`,
    );
  upstream.exec(`CREATE TABLE "t" (${columns.join(', ')})`);
  const insert = upstream.prepare(
    `INSERT INTO "t" (${table.columns.map(({ name }) => quoted(name)).join(', ')}) VALUES (${table.columns.map(() => '?').join(', ')})`,
  );
  for (const row of table.rows) insert.run(...row);
  return upstream;
}

// The storage classes each column holds, read back from the file.
function storedClasses(
  path: string,
  columns: readonly string[],
): ReadonlyMap<string, ReadonlySet<StoredClass>> {
  using upstream = open(path, { readOnly: true });
  return new Map(
    columns.map((name) => [
      name,
      new Set(
        upstream
          .prepare(
            `SELECT DISTINCT typeof(${quoted(name)}) AS class FROM "t" WHERE ${quoted(name)} IS NOT NULL`,
          )
          .all()
          .map((row) => {
            const stored = String(row.class);
            if (
              stored !== 'integer' &&
              stored !== 'real' &&
              stored !== 'text' &&
              stored !== 'blob'
            )
              throw new TypeError(`SQLite gave the class ${stored}`);
            return stored;
          }),
      ),
    ]),
  );
}

const typedField = {
  integer: { type: 'string', format: 'int64' },
  real: { type: 'number' },
  text: { type: 'string' },
  blob: { type: 'string', contentEncoding: 'base64' },
} as const;

// The sibling field of each column that holds several classes: <column>_type,
// or the next free name, comparing names without case.
function variantSiblings(
  columns: readonly string[],
  classes: ReadonlyMap<string, ReadonlySet<StoredClass>>,
): ReadonlyMap<string, string> {
  const taken = new Set(columns.map((name) => name.toLowerCase()));
  const siblings = new Map<string, string>();
  for (const name of columns) {
    if ((classes.get(name)?.size ?? 0) <= 1) continue;
    let sibling = `${name}_type`;
    for (let next = 1; taken.has(sibling.toLowerCase()); next += 1)
      sibling = `${name}_type_${next}`;
    taken.add(sibling.toLowerCase());
    siblings.set(name, sibling);
  }
  return siblings;
}

// The fields D3 gives the table: a column whose cells hold one class is a
// field of that class; a column that holds none is typed by its declared
// affinity; a column that holds several is its value as text, with the class
// beside it in <column>_type, or the next free name.
function expectedFields(
  columns: readonly GeneratedColumn[],
  classes: ReadonlyMap<string, ReadonlySet<StoredClass>>,
) {
  const siblings = variantSiblings(
    columns.map(({ name }) => name),
    classes,
  );
  const nullable = (type: string, notNull: boolean) =>
    notNull ? type : [type, 'null'];
  return Object.fromEntries(
    columns.flatMap(({ name, declaredType, notNull }) => {
      const sibling = siblings.get(name);
      if (sibling !== undefined)
        return [
          [name, { type: nullable('string', notNull) }],
          [sibling, { type: nullable('string', notNull) }],
        ];
      const [held] = classes.get(name) ?? [];
      const empty = emptyColumnClass[declaredType];
      if (empty === undefined)
        throw new TypeError(`No class is written out for ${declaredType}`);
      const { type, ...format } = typedField[held ?? empty];
      return [[name, { type: nullable(type, notNull), ...format }]];
    }),
  );
}

test('a keyless table is one stream, named after the table, that loads only in full', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec('CREATE TABLE "visits log" (url TEXT, seen INTEGER)');
  }
  const source = new SQLiteSource({ path, name: 'browser' });

  const { streams } = await source.discover({
    signal: t.signal,
  });

  assert.deepEqual(
    {
      identity: source.identity,
      streams: streams.map(({ name, primaryKey, supportedSyncModes }) => ({
        name,
        primaryKey,
        supportedSyncModes,
      })),
    },
    {
      identity: 'sqlite:browser',
      streams: [
        {
          name: 'visits log',
          primaryKey: [],
          supportedSyncModes: ['full_refresh'],
        },
      ],
    },
  );
});

test('each field takes its type from the classes its column holds, not from the declared type', async (t) => {
  await fc.assert(
    fc.property(generatedTable, async (table) => {
      await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
      const path = join(scratch.path, 'upstream.db');
      using _writer = writeUpstream(path, table);
      const columns = [
        ...table.columns,
        ...(table.generated === null
          ? []
          : [
              {
                name: 'g',
                declaredType: table.generated.declaredType,
                notNull: false,
              },
            ]),
      ];

      const { streams } = await new SQLiteSource({
        path,
        name: 'shop',
      }).discover({ signal: t.signal });

      assert.deepEqual(
        Object.fromEntries(
          Object.entries(streams[0]?.jsonSchema.properties ?? {}).map(
            ([name, { description: _, ...field }]) => [name, field],
          ),
        ),
        expectedFields(
          columns,
          storedClasses(
            path,
            columns.map(({ name }) => name),
          ),
        ),
      );
    }),
  );
});

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = open(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// A host's one connection: each discovered stream copied in full into the
// view the host names after it.
async function fullRefresh(
  source: SQLiteSource,
  directory: string,
  signal: AbortSignal,
) {
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(directory, 'out.sqlite') }),
  );
  const { streams } = await source.discover({ signal });
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'sqlite',
        source,
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: `${source.identity}/${stream.name}`,
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

type Stored = null | bigint | number | string | Uint8Array;

function stored(value: unknown): Stored {
  if (
    value === null ||
    typeof value === 'bigint' ||
    typeof value === 'number' ||
    typeof value === 'string' ||
    value instanceof Uint8Array
  )
    return value;
  throw new TypeError(`SQLite returned ${typeof value}`);
}

// The upstream's files, the database and its WAL and shared memory, as hex,
// by name: a read that writes changes one, and one that makes a file adds it.
async function files(directory: string) {
  return Object.fromEntries(
    await Promise.all(
      (await readdir(directory))
        .filter((name) => name.startsWith('upstream.db'))
        .sort()
        .map(async (name) => [
          name,
          name.endsWith('-shm')
            ? 'present'
            : (await readFile(join(directory, name))).toHex(),
        ]),
    ),
  );
}

// The upstream table's rows, each cell as SQLite holds it.
function upstreamRows(
  path: string,
  columns: readonly string[],
  siblings: ReadonlyMap<string, string>,
): Stored[][] {
  using upstream = open(path, { readOnly: true });
  return upstream
    .prepare(`SELECT ${columns.map(quoted).join(', ')} FROM "t"`, {
      readBigInts: true,
    })
    .all()
    .map((row) =>
      columns.map((name) => {
        const cell = stored(row[name]);
        // elt-sqlite stores a number field in a REAL column, where SQLite
        // keeps -0 as 0 (backlog #9417). A variant cell carries -0 as text,
        // so it keeps the sign and is compared exactly.
        return Object.is(cell, -0) && !siblings.has(name) ? 0 : cell;
      }),
    );
}

// The loaded rows of view t, each cell turned back into the value SQLite
// held upstream: a variant cell by the class in its sibling field. The
// catalog maps each field to the column the naming rule gave it.
function loadedRows(
  directory: string,
  columns: readonly string[],
  siblings: ReadonlyMap<string, string>,
): Stored[][] {
  using destination = open(join(directory, 'out.sqlite'), { readOnly: true });
  const named = new Map(
    destination
      .prepare(
        `SELECT name, description FROM catalog WHERE kind = 'column' AND name LIKE 't.%'`,
      )
      .all()
      .map(({ name, description }) => {
        const column = String(name).slice('t.'.length);
        const field = /Source field: "(.*)"\.$/.exec(String(description));
        return [field?.[1] ?? column, column];
      }),
  );
  const column = (field: string) => {
    const column = named.get(field);
    if (column === undefined) throw new TypeError(`No column for ${field}`);
    return column;
  };
  return destination
    .prepare(
      `SELECT ${[...columns, ...siblings.values()]
        .map((field) => quoted(column(field)))
        .join(', ')} FROM "t"`,
      { readBigInts: true },
    )
    .all()
    .map((row) =>
      columns.map((name) => {
        const cell = stored(row[column(name)]);
        const sibling = siblings.get(name);
        return sibling === undefined
          ? cell
          : decoded(cell, stored(row[column(sibling)]));
      }),
    );
}

function decoded(text: Stored, type: Stored): Stored {
  if (text === null) return null;
  const value = String(text);
  switch (type) {
    case 'integer':
      return BigInt(value);
    case 'real':
      return Number(value);
    case 'blob':
      return new Uint8Array(Buffer.from(value, 'base64'));
    case 'text':
      return value;
    default:
      throw new TypeError(`A variant cell names the class ${String(type)}`);
  }
}

// Rows as a sorted list of their printed cells, so two lists of rows compare
// as multisets: a keyless table orders nothing and may repeat a row.
const multiset = (rows: readonly (readonly Stored[])[]) =>
  rows
    .map((row) =>
      JSON.stringify(
        row.map((cell) =>
          cell instanceof Uint8Array
            ? ['blob', cell.toHex()]
            : typeof cell === 'bigint'
              ? ['integer', String(cell)]
              : typeof cell === 'number'
                ? ['real', Object.is(cell, -0) ? '-0' : String(cell)]
                : [typeof cell, cell],
        ),
      ),
    )
    .sort();

test('a full refresh loads every row of a keyless table, each value as SQLite holds it, and leaves the file as it was', async (t) => {
  await fc.assert(
    fc.property(generatedTable, async (table) => {
      await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
      const path = join(scratch.path, 'upstream.db');
      using _writer = writeUpstream(path, table);
      const names = [
        ...table.columns.map(({ name }) => name),
        ...(table.generated === null ? [] : ['g']),
      ];
      const siblings = variantSiblings(names, storedClasses(path, names));
      const before = await files(scratch.path);
      const source = new SQLiteSource({ path, name: 'shop' });

      await (await fullRefresh(source, scratch.path, t.signal)).run();

      assert.deepEqual(
        {
          rows: multiset(loadedRows(scratch.path, names, siblings)),
          files: await files(scratch.path),
        },
        { rows: multiset(upstreamRows(path, names, siblings)), files: before },
      );
    }),
  );
});

test('a second full refresh after any change to the rows leaves exactly the rows the table holds then', async (t) => {
  await fc.assert(
    fc.property(
      generatedTable.chain((table) =>
        fc.record({
          table: fc.constant(table),
          later: fc.array(
            fc.tuple(...table.columns.map(({ notNull }) => value(notNull))),
            { maxLength: 6 },
          ),
        }),
      ),
      async ({ table, later }) => {
        await using scratch = await new TemporaryFiles().directory(
          'elt-sqlite-',
        );
        const path = join(scratch.path, 'upstream.db');
        using _writer = writeUpstream(path, table);
        const names = [
          ...table.columns.map(({ name }) => name),
          ...(table.generated === null ? [] : ['g']),
        ];
        const pipeline = await fullRefresh(
          new SQLiteSource({ path, name: 'shop' }),
          scratch.path,
          t.signal,
        );
        await pipeline.run();
        {
          using upstream = open(path);
          upstream.exec('DELETE FROM "t"');
          const insert = upstream.prepare(
            `INSERT INTO "t" (${table.columns.map(({ name }) => quoted(name)).join(', ')}) VALUES (${table.columns.map(() => '?').join(', ')})`,
          );
          for (const row of later) insert.run(...row);
        }

        await pipeline.run();

        const siblings = variantSiblings(names, storedClasses(path, names));
        assert.deepEqual(
          multiset(loadedRows(scratch.path, names, siblings)),
          multiset(upstreamRows(path, names, siblings)),
        );
      },
    ),
  );
});

test('a column that holds several classes gets its class beside it, in the first name its table leaves free', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("a", "A_TYPE", "a_type_1", "b", "B_TYPE");
       INSERT INTO "t" VALUES (1, NULL, NULL, x'00', NULL),
         ('one', NULL, NULL, 2.5, NULL)`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(Object.keys(streams[0]?.jsonSchema.properties ?? {}), [
    'a',
    'a_type_2',
    'A_TYPE',
    'a_type_1',
    'b',
    'b_type_1',
    'B_TYPE',
  ]);
});

test('discovery lists the tables an app made, not the tables SQLite keeps for itself or for a full-text index', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "visits log" (url TEXT);
       CREATE TABLE "orders" (id INTEGER PRIMARY KEY AUTOINCREMENT, total REAL);
       INSERT INTO "orders" (total) VALUES (9.5);
       CREATE VIRTUAL TABLE "docs" USING fts5(body);
       ANALYZE;
       CREATE TABLE "a" (x);`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    streams.map(({ name }) => name),
    ['a', 'orders', 'visits log'],
  );
});

// A read of every stream of source from no checkpoint, as a run's first read:
// each extract resumes with no state and the map states of a claim that no
// run commits. Copied from books.test.ts (backlog #6626).
async function readAll(source: SQLiteSource, signal: AbortSignal) {
  const { streams } = await source.discover({ signal });
  return async () => {
    const catalog = streams.map(
      (stream) =>
        new CopyConfiguration(stream, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
    );
    const group = new ConsumerGroup(
      'test',
      new CheckpointStore(new SqliteDatabase(open(':memory:'))),
    );
    const none: Format<null> = {
      version: 1,
      encode: () => null,
      decode: () => null,
    };
    const resumed = new Map(
      await Promise.all(
        catalog.map(
          async (configuration): Promise<[string, ResumedPartition[]]> => [
            configuration.stream.name,
            [
              {
                scope: '0',
                partition: null,
                state: null,
                states: await group.claim(
                  { stream: configuration.stream.name, partition: '0' },
                  none,
                ),
              },
            ],
          ],
        ),
      ),
    );
    const messages = await Array.fromAsync(
      source.read(catalog, resumed, { signal, clock: globalThis }),
    );
    return messages
      .filter(
        (message) =>
          message instanceof StreamStatus && message.status === 'FAILED',
      )
      .map((status) =>
        status instanceof StreamStatus
          ? [status.stream, source.failureType(status.error)]
          : [],
      )
      .sort();
  };
}

test('a read that finds a value of a class its discovery did not see fails as a transient failure, which a new discovery heals', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(`CREATE TABLE "t" ("n" INTEGER); INSERT INTO "t" VALUES (1)`);
  }
  const source = new SQLiteSource({ path, name: 'shop' });
  const read = await readAll(source, t.signal);
  {
    using upstream = open(path);
    upstream.exec(`INSERT INTO "t" VALUES ('one')`);
  }

  assert.deepEqual(await read(), [['t', 'transient']]);
});

test('a read of a table or a column dropped since its discovery fails as a transient failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "gone" ("n"); CREATE TABLE "kept" ("n", "dropped")`,
    );
  }
  const source = new SQLiteSource({ path, name: 'shop' });
  const read = await readAll(source, t.signal);
  {
    using upstream = open(path);
    upstream.exec(
      `DROP TABLE "gone"; ALTER TABLE "kept" DROP COLUMN "dropped"`,
    );
  }

  assert.deepEqual(await read(), [
    ['gone', 'transient'],
    ['kept', 'transient'],
  ]);
});
