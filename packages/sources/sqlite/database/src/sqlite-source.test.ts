import assert from 'node:assert/strict';
import { isUtf8 } from 'node:buffer';
import { spawnSync } from 'node:child_process';
import { rmSync } from 'node:fs';
import {
  chmod,
  copyFile,
  open as openFile,
  readFile,
  readdir,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import { createClock } from '@sinonjs/fake-timers';
import { ChangeWatcher, SemaphoreSlim } from '@zukhruf/async';
import {
  CheckpointStore,
  ConsumerGroup,
  type Format,
} from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { TemporaryFiles } from '@zukhruf/fs';
import { quoteIdentifier as quoted } from '@zukhruf/sql/sqlite';
import { RollbackJournal, open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import * as fc from 'fast-check';

import {
  Connection,
  Copy,
  CopyConfiguration,
  CopyProgress,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type ResumedPartition,
  StreamStatus,
  passChannels,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

import { SQLiteSource } from './sqlite-source.ts';

// What one cell is, read from the file by the test: its storage class, split
// where a field cannot hold every value of the class.
type CellKind =
  | 'integer'
  | 'large integer'
  | 'real'
  | 'infinite real'
  | 'text'
  | 'malformed text'
  | 'blob';

// The class of a column's main field, from its declared type.
type Main = 'integer' | 'real' | 'numeric' | 'text' | 'blob';

// The class of a side field, which holds the cells the main field cannot.
type Side = 'integer' | 'real' | 'text' | 'blob' | 'malformed';

// TEXT bytes that are not UTF-8, as SQLite holds them.
type Malformed = { readonly malformed: Uint8Array };

type GeneratedColumn = {
  readonly name: string;
  readonly declaredType: string;
  readonly notNull: boolean;
};

type Cell = null | bigint | number | string | Uint8Array | Malformed;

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

// Declared types, each with the class of its column's main field: its
// affinity by SQLite's rules (datatype3, 3.1), with NUMERIC a number that
// holds integers within 2^53 and reals, and no declared type text. Written
// out, not computed, so a wrong rule or a wrong rule order in the source
// cannot pass by agreeing with a copy here. It includes the names apps give
// dates and flags, and names that match two rules, which the first decides.
const mainClass: Readonly<Record<string, Main>> = {
  '': 'text',
  INTEGER: 'integer',
  INT: 'integer',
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
  BLOBFLOAT: 'blob',
  NUMERIC: 'numeric',
  'DECIMAL(10,2)': 'numeric',
  DATETIME: 'numeric',
  BOOLEAN: 'numeric',
};
const declaredTypes = Object.keys(mainClass);

// Names that collide with the sibling a mixed column adds (a_type), that
// differ only in case, which SQLite treats as one name, and that need quotes
// in SQL and a new name in the destination.
const columnNames = [
  'a',
  'B',
  'a_type',
  'a_type_1',
  'b_type',
  'two words',
  'rowid',
];

const value = (notNull: boolean): fc.Arbitrary<Cell> =>
  fc.oneof(
    ...(notNull ? [] : [fc.constant(null)]),
    fc.constantFrom(
      -0,
      0,
      2n ** 53n - 1n,
      2n ** 53n,
      2n ** 53n + 1n,
      -(2n ** 53n - 1n),
      -(2n ** 53n),
      -(2n ** 53n) - 1n,
      Infinity,
      -Infinity,
      '\uFFFD',
    ),
    // 0xFF is never UTF-8, so these bytes stay malformed as TEXT.
    fc.uint8Array({ maxLength: 5 }).map((bytes): Malformed => ({
      malformed: Uint8Array.of(...bytes, 0xff),
    })),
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
  insertRows(upstream, table.columns, table.rows);
  return upstream;
}

// Inserts rows into t; malformed bytes go in as TEXT, as an app that writes
// bytes it never checked leaves them.
function insertRows(
  upstream: ReturnType<typeof open>,
  columns: readonly GeneratedColumn[],
  rows: readonly (readonly Cell[])[],
): void {
  for (const row of rows)
    upstream
      .prepare(
        `INSERT INTO "t" (${columns.map(({ name }) => quoted(name)).join(', ')}) VALUES (${row
          .map((cell) =>
            cell !== null && typeof cell === 'object' && 'malformed' in cell
              ? 'CAST(? AS TEXT)'
              : '?',
          )
          .join(', ')})`,
      )
      .run(
        ...row.map((cell) =>
          cell !== null && typeof cell === 'object' && 'malformed' in cell
            ? cell.malformed
            : cell,
        ),
      );
}

// The kinds of cell each column holds, read back from the file.
function heldKinds(
  path: string,
  columns: readonly string[],
  relation = 't',
): ReadonlyMap<string, ReadonlySet<CellKind>> {
  using upstream = open(path, { readOnly: true });
  return new Map(
    columns.map((name) => {
      const held = new Set<CellKind>();
      for (const row of upstream
        .prepare(
          `SELECT typeof(${quoted(name)}) AS class, CAST(${quoted(name)} AS BLOB) AS bytes, ${quoted(name)} AS value FROM ${quoted(relation)} WHERE ${quoted(name)} IS NOT NULL`,
          { readBigInts: true },
        )
        .iterate()) {
        const { class: stored, value, bytes } = row;
        if (stored === 'integer' && typeof value === 'bigint')
          held.add(
            value > BigInt(Number.MAX_SAFE_INTEGER) ||
              value < BigInt(Number.MIN_SAFE_INTEGER)
              ? 'large integer'
              : 'integer',
          );
        else if (stored === 'real')
          held.add(Number.isFinite(value) ? 'real' : 'infinite real');
        else if (stored === 'text')
          held.add(
            bytes instanceof Uint8Array && !isUtf8(bytes)
              ? 'malformed text'
              : 'text',
          );
        else if (stored === 'blob') held.add('blob');
        else throw new TypeError(`SQLite gave the class ${String(stored)}`);
      }
      return [name, held];
    }),
  );
}

const fits: Readonly<Record<Main, readonly CellKind[]>> = {
  integer: ['integer', 'large integer'],
  real: ['real'],
  numeric: ['integer', 'real'],
  text: ['text'],
  blob: ['blob'],
};

const sideOf: Readonly<Record<CellKind, Side>> = {
  integer: 'integer',
  'large integer': 'integer',
  real: 'real',
  'infinite real': 'real',
  text: 'text',
  'malformed text': 'malformed',
  blob: 'blob',
};

const sideOrder: readonly Side[] = [
  'integer',
  'real',
  'text',
  'blob',
  'malformed',
];

type ColumnLayout = {
  readonly name: string;
  readonly main: Main;
  readonly sides: readonly { readonly side: Side; readonly field: string }[];
};

// Each column's main field, by its declared type, and a side field for each
// class of cell the main field cannot hold, named <column>_<class>, or the
// next free name, comparing names without case.
function layout(
  columns: readonly { readonly name: string; readonly declaredType: string }[],
  kinds: ReadonlyMap<string, ReadonlySet<CellKind>>,
): ColumnLayout[] {
  const taken = new Set(columns.map(({ name }) => name.toLowerCase()));
  return columns.map(({ name, declaredType }) => {
    const main = mainClass[declaredType];
    if (main === undefined)
      throw new TypeError(`No main class is written out for ${declaredType}`);
    const held = [...(kinds.get(name) ?? [])];
    const sides = sideOrder
      .filter((side) =>
        held.some(
          (kind) => !fits[main].includes(kind) && sideOf[kind] === side,
        ),
      )
      .map((side) => {
        const base = `${name}_${side}`;
        let field = base;
        for (let next = 1; taken.has(field.toLowerCase()); next += 1)
          field = `${base}_${next}`;
        taken.add(field.toLowerCase());
        return { side, field };
      });
    return { name, main, sides };
  });
}

const mainField = {
  integer: { type: 'string', format: 'int64' },
  real: { type: 'number' },
  numeric: { type: 'number' },
  text: { type: 'string' },
  blob: { type: 'string', contentEncoding: 'base64' },
} as const;

const sideField = {
  integer: { type: 'string', format: 'int64' },
  real: { type: 'string' },
  text: { type: 'string' },
  blob: { type: 'string', contentEncoding: 'base64' },
  malformed: { type: 'string', contentEncoding: 'base64' },
} as const;

// The fields the table loads as: each column's main field, nullable unless
// the column is NOT NULL and holds no cell a side field takes, then its side
// fields, each nullable.
function expectedFields(
  columns: readonly GeneratedColumn[],
  kinds: ReadonlyMap<string, ReadonlySet<CellKind>>,
) {
  const notNull = new Map(columns.map(({ name, notNull }) => [name, notNull]));
  return Object.fromEntries(
    layout(columns, kinds).flatMap(
      ({ name, main, sides }): [string, object][] => {
        const { type, ...format } = mainField[main];
        return [
          [
            name,
            {
              type:
                notNull.get(name) === true && sides.length === 0
                  ? type
                  : [type, 'null'],
              ...format,
            },
          ],
          ...sides.map(({ side, field }): [string, object] => {
            const { type: sideType, ...sideFormat } = sideField[side];
            return [field, { type: [sideType, 'null'], ...sideFormat }];
          }),
        ];
      },
    ),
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

test("each main field takes its column's declared affinity, and a side field holds each class of cell the main field cannot", async (t) => {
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
          heldKinds(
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
const fullRefresh = {
  syncMode: 'full_refresh',
  destinationSyncMode: 'overwrite',
} as const;
const snapshot = {
  syncMode: 'incremental',
  destinationSyncMode: 'append_dedup',
} as const;

async function pipeline(
  source: SQLiteSource,
  directory: string,
  signal: AbortSignal,
  modes: typeof fullRefresh | typeof snapshot,
  clock: PipelineClock = globalThis,
) {
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(directory, 'out.sqlite') }),
  );
  const { streams } = await source.discover({ signal });
  return new Pipeline({
    clock,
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
              ...modes,
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

type Stored = null | bigint | number | string | Uint8Array | Malformed;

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
        .map(async (name): Promise<[string, string]> => [
          name,
          name.endsWith('-shm')
            ? 'present'
            : (await readFile(join(directory, name))).toHex(),
        ]),
    ),
  );
}

// The upstream table's rows, each cell as SQLite holds it, as its field
// holds it: a main field of a NUMERIC column holds an integer as a number,
// and a main number field keeps -0 as 0, since elt-sqlite stores a number in
// a REAL column (backlog #9417). A side field keeps both.
function upstreamRows(
  path: string,
  columns: readonly ColumnLayout[],
  relation = 't',
): Stored[][] {
  using upstream = open(path, { readOnly: true });
  return upstream
    .prepare(
      `SELECT ${columns
        .map(
          ({ name }, index) =>
            `CASE WHEN typeof(${quoted(name)}) = 'text' THEN CAST(${quoted(name)} AS BLOB) ELSE ${quoted(name)} END AS "${index}", typeof(${quoted(name)}) AS "class ${index}"`,
        )
        .join(', ')} FROM ${quoted(relation)}`,
      { readBigInts: true },
    )
    .all()
    .map((row) =>
      columns.map(({ main }, index) => {
        const value = row[index];
        if (row[`class ${index}`] === 'text' && value instanceof Uint8Array)
          return isUtf8(value)
            ? new TextDecoder().decode(value)
            : { malformed: value };
        const cell = stored(value);
        if (
          main === 'numeric' &&
          typeof cell === 'bigint' &&
          cell <= BigInt(Number.MAX_SAFE_INTEGER) &&
          cell >= BigInt(Number.MIN_SAFE_INTEGER)
        )
          return Number(cell);
        if ((main === 'real' || main === 'numeric') && Object.is(cell, -0))
          return 0;
        return cell;
      }),
    );
}

// The loaded rows of the view the host names after relation, each cell
// turned back into the value SQLite held upstream: the main field's value,
// else the side field that holds it. The catalog maps each field to the
// column the naming rule gave it.
function loadedRows(
  directory: string,
  columns: readonly ColumnLayout[],
  relation = 't',
): Stored[][] {
  using destination = open(join(directory, 'out.sqlite'), { readOnly: true });
  const named = new Map(
    destination
      .prepare(
        `SELECT name, description FROM catalog WHERE kind = 'column' AND substr(name, 1, length(?)) = ?`,
      )
      .all(`${relation}.`, `${relation}.`)
      .map(({ name, description }) => {
        const column = String(name).slice(`${relation}.`.length);
        const field = /Source field: "(.*)"\.$/.exec(String(description));
        return [field?.[1] ?? column, column];
      }),
  );
  const column = (field: string) => {
    const found = named.get(field);
    if (found === undefined) throw new TypeError(`No column for ${field}`);
    return found;
  };
  return destination
    .prepare(
      `SELECT ${columns
        .flatMap(({ name, sides }) => [
          name,
          ...sides.map(({ field }) => field),
        ])
        .map((field) => quoted(column(field)))
        .join(', ')} FROM ${quoted(relation)}`,
      { readBigInts: true },
    )
    .all()
    .map((row) =>
      columns.map(({ name, sides }) => {
        const main = stored(row[column(name)]);
        const filled = [name, ...sides.map(({ field }) => field)].filter(
          (field) => row[column(field)] !== null,
        );
        if (filled.length > 1)
          throw new TypeError(`Column ${name} filled ${filled.join(', ')}`);
        if (main !== null) return main;
        for (const { side, field } of sides) {
          const cell = stored(row[column(field)]);
          if (cell === null) continue;
          if (side === 'real') return Number(cell);
          if (side === 'malformed' && cell instanceof Uint8Array)
            return { malformed: cell };
          return cell;
        }
        return null;
      }),
    );
}

// Puts rows in the order of their JSON text, for a list that has no order.
const byText = (a: unknown, b: unknown) =>
  JSON.stringify(a).localeCompare(JSON.stringify(b));

// Rows as a sorted list of their printed cells, so two lists of rows compare
// as multisets: a keyless table orders nothing and may repeat a row.
const multiset = (rows: readonly (readonly Stored[])[]) =>
  rows
    .map((row) =>
      JSON.stringify(
        row.map((cell) =>
          cell instanceof Uint8Array
            ? ['blob', cell.toHex()]
            : cell !== null && typeof cell === 'object'
              ? ['malformed', cell.malformed.toHex()]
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
      const columns = [
        ...table.columns,
        ...(table.generated === null
          ? []
          : [{ name: 'g', declaredType: table.generated.declaredType }]),
      ];
      const layouts = layout(
        columns,
        heldKinds(
          path,
          columns.map(({ name }) => name),
        ),
      );
      const before = await files(scratch.path);
      const source = new SQLiteSource({ path, name: 'shop' });

      await (await pipeline(source, scratch.path, t.signal, fullRefresh)).run();

      assert.deepEqual(
        {
          rows: multiset(loadedRows(scratch.path, layouts)),
          files: await files(scratch.path),
        },
        { rows: multiset(upstreamRows(path, layouts)), files: before },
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
        const columns = [
          ...table.columns,
          ...(table.generated === null
            ? []
            : [{ name: 'g', declaredType: table.generated.declaredType }]),
        ];
        const loading = await pipeline(
          new SQLiteSource({ path, name: 'shop' }),
          scratch.path,
          t.signal,
          fullRefresh,
        );
        await loading.run();
        {
          using upstream = open(path);
          upstream.exec('DELETE FROM "t"');
          insertRows(upstream, table.columns, later);
        }

        await loading.run();

        const layouts = layout(
          columns,
          heldKinds(
            path,
            columns.map(({ name }) => name),
          ),
        );
        assert.deepEqual(
          multiset(loadedRows(scratch.path, layouts)),
          multiset(upstreamRows(path, layouts)),
        );
      },
    ),
  );
});

test('a cell its main field cannot hold goes to a side field of its class, in the first name its table leaves free', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("a", "A_INTEGER", "a_integer_1", "b" TEXT, "B_BLOB");
       INSERT INTO "t" VALUES (1, NULL, NULL, x'00', NULL),
         ('one', NULL, NULL, 'two', NULL)`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(Object.keys(streams[0]?.jsonSchema.properties ?? {}), [
    'a',
    'a_integer_2',
    'A_INTEGER',
    'a_integer_1',
    'b',
    'b_blob_1',
    'B_BLOB',
  ]);
});

test('discovery lists the tables and virtual tables an app made, not the tables SQLite keeps for itself or a full-text index keeps for its own', async (t) => {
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
       CREATE TABLE "a" (x);
       CREATE TABLE "sqlite2" (x);`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    streams.map(({ name }) => name),
    ['a', 'docs', 'orders', 'sqlite2', 'visits log'],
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
    return {
      failed: messages
        .filter(
          (message) =>
            message instanceof StreamStatus && message.status === 'FAILED',
        )
        .map((status) =>
          status instanceof StreamStatus
            ? [status.stream, source.failureType(status.error)]
            : [],
        )
        .sort(byText),
      records: messages.flatMap((message) =>
        'data' in message ? [message.data] : [],
      ),
    };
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

  assert.deepEqual((await read()).failed, [['t', 'transient']]);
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

  assert.deepEqual((await read()).failed, [
    ['gone', 'transient'],
    ['kept', 'transient'],
  ]);
});

test('a table with no rowid loads a TEXT cell whose bytes are not UTF-8 as those bytes in a malformed side field, and a stored U+FFFD as text', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "v") WITHOUT ROWID;
       INSERT INTO "t" VALUES (1, CAST(x'61ff' AS TEXT)), (2, char(65533))`,
    );
  }
  const source = new SQLiteSource({ path, name: 'shop' });

  await (await pipeline(source, scratch.path, t.signal, fullRefresh)).run();

  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    destination
      .prepare('SELECT "v", "v_malformed" FROM "t" ORDER BY "k"')
      .all()
      .map((row) => ({ ...row })),
    [
      { v: null, v_malformed: Uint8Array.of(0x61, 0xff) },
      { v: '\uFFFD', v_malformed: null },
    ],
  );
});

test('an infinite real loads as exact text in a real side field, and the finite reals of its column in the main field', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("i" INTEGER, "r" REAL, "p" REAL, "n" REAL);
       INSERT INTO "t" VALUES (1, 1.5, 9e999, 2.5), (2, 9e999, 1.5, -9e999),
         (3, -9e999, 2.5, 1.5)`,
    );
  }
  const source = new SQLiteSource({ path, name: 'shop' });
  const { streams } = await source.discover({ signal: t.signal });
  assert.deepEqual(Object.keys(streams[0]?.jsonSchema.properties ?? {}), [
    'i',
    'r',
    'r_real',
    'p',
    'p_real',
    'n',
    'n_real',
  ]);

  await (await pipeline(source, scratch.path, t.signal, fullRefresh)).run();

  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    destination
      .prepare(
        'SELECT "r", "r_real", "p", "p_real", "n", "n_real" FROM "t" ORDER BY "i"',
      )
      .all()
      .map((row) => ({ ...row })),
    [
      {
        r: 1.5,
        r_real: null,
        p: null,
        p_real: 'Infinity',
        n: 2.5,
        n_real: null,
      },
      {
        r: null,
        r_real: 'Infinity',
        p: 1.5,
        p_real: null,
        n: null,
        n_real: '-Infinity',
      },
      {
        r: null,
        r_real: '-Infinity',
        p: 2.5,
        p_real: null,
        n: 1.5,
        n_real: null,
      },
    ],
  );
});

test('an empty column whose declared type matches two affinity rules takes the type of the rule SQLite applies first', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("a" CHARINT, "b" "FLOATING POINT", "c" BLOBTEXT, "d" "DOUBLE PRECISION", "e", "f" BLOBFLOAT)`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    Object.fromEntries(
      Object.entries(streams[0]?.jsonSchema.properties ?? {}).map(
        ([name, { description: _, ...field }]) => [name, field],
      ),
    ),
    {
      a: { type: ['string', 'null'], format: 'int64' },
      b: { type: ['string', 'null'], format: 'int64' },
      c: { type: ['string', 'null'] },
      d: { type: ['number', 'null'] },
      e: { type: ['string', 'null'] },
      f: { type: ['string', 'null'], contentEncoding: 'base64' },
    },
  );
});

test('an integer past 2^53 reads with every digit', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("n" INTEGER);
       INSERT INTO "t" VALUES (9007199254740993), (-9223372036854775808)`,
    );
  }
  const source = new SQLiteSource({ path, name: 'shop' });
  const read = await readAll(source, t.signal);

  assert.deepEqual((await read()).records, [
    { n: '9007199254740993' },
    { n: '-9223372036854775808' },
  ]);
});

test('a table with a primary key is a stream keyed by it in key order, which loads in full or as a snapshot that deletes vanished rows; a key column holding a cell no key field can hold leaves the table keyless', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "orders" ("id" INTEGER PRIMARY KEY, "total" REAL);
       CREATE TABLE "pairs" ("a" TEXT, "b" INTEGER, "v", PRIMARY KEY ("b", "a")) WITHOUT ROWID;
       CREATE TABLE "mixed" ("k" PRIMARY KEY, "v");
       INSERT INTO "mixed" VALUES (1, 'x'), ('one', 'y')`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    streams.map(
      ({
        name,
        primaryKey,
        supportedSyncModes,
        sourceDefinedCursor,
        emitsDeletes,
      }) => ({
        name,
        primaryKey,
        supportedSyncModes,
        sourceDefinedCursor,
        emitsDeletes,
      }),
    ),
    [
      {
        name: 'mixed',
        primaryKey: [],
        supportedSyncModes: ['full_refresh'],
        sourceDefinedCursor: undefined,
        emitsDeletes: undefined,
      },
      {
        name: 'orders',
        primaryKey: ['id'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
      },
      {
        name: 'pairs',
        primaryKey: ['b', 'a'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
      },
    ],
  );
});

test('the stream of a table with a primary key declares listsEveryRow, since each read lists every row, and the stream of a keyless table does not', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "orders" ("id" INTEGER PRIMARY KEY, "total" REAL);
       CREATE TABLE "notes" ("body" TEXT)`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    streams.map(({ name, listsEveryRow }) => ({ name, listsEveryRow })),
    [
      { name: 'notes', listsEveryRow: undefined },
      { name: 'orders', listsEveryRow: true },
    ],
  );
});

// A keyed table and what a sequence of changes does to it: the table's key
// is an INTEGER PRIMARY KEY (its rowid), a TEXT key, or a composite key of a
// table WITHOUT ROWID; its other columns hold any class.
type KeyedTable = {
  readonly journal: 'delete' | 'wal';
  readonly key: 'integer' | 'text' | 'composite';
  readonly values: readonly GeneratedColumn[];
};

type Key = readonly (bigint | string)[];

type Upstream = {
  readonly table: KeyedTable;
  readonly writer: ReturnType<typeof open>;
  readonly path: string;
  readonly directory: string;
  readonly run: () => Promise<readonly { count: number; deleted: number }[]>;
};

const keyColumns = (table: KeyedTable) =>
  table.key === 'composite' ? ['k', 'j'] : ['k'];

class Upsert implements fc.AsyncCommand<object, Upstream> {
  readonly #key: Key;
  readonly #cells: readonly Cell[];

  constructor(key: Key, cells: readonly Cell[]) {
    this.#key = key;
    this.#cells = cells;
  }

  check = () => true;

  async run(_model: object, { table, writer }: Upstream): Promise<void> {
    const names = [
      ...keyColumns(table),
      ...table.values.map(({ name }) => name),
    ];
    const cells = [...this.#key, ...this.#cells];
    writer
      .prepare(
        `INSERT OR REPLACE INTO "t" (${names.map(quoted).join(', ')}) VALUES (${cells
          .map((cell) =>
            cell !== null && typeof cell === 'object' && 'malformed' in cell
              ? 'CAST(? AS TEXT)'
              : '?',
          )
          .join(', ')})`,
      )
      .run(
        ...cells.map((cell) =>
          cell !== null && typeof cell === 'object' && 'malformed' in cell
            ? cell.malformed
            : cell,
        ),
      );
  }

  toString = () => `upsert ${String(this.#key)}`;
}

class Delete implements fc.AsyncCommand<object, Upstream> {
  readonly #key: Key;

  constructor(key: Key) {
    this.#key = key;
  }

  check = () => true;

  async run(_model: object, { table, writer }: Upstream): Promise<void> {
    writer
      .prepare(
        `DELETE FROM "t" WHERE ${keyColumns(table)
          .map((name) => `${quoted(name)} = ?`)
          .join(' AND ')}`,
      )
      .run(...this.#key);
  }

  toString = () => `delete ${String(this.#key)}`;
}

// A sync, then a second sync with no change between: the first leaves the
// destination equal to the table, and the second writes and deletes nothing.
class Sync implements fc.AsyncCommand<object, Upstream> {
  check = () => true;

  async run(_model: object, upstream: Upstream): Promise<void> {
    const columns = [
      ...keyColumns(upstream.table).map((name) => ({
        name,
        declaredType:
          name === 'k' && upstream.table.key !== 'text' ? 'INTEGER' : 'TEXT',
      })),
      ...upstream.table.values,
    ];
    await upstream.run();
    const layouts = layout(
      columns,
      heldKinds(
        upstream.path,
        columns.map(({ name }) => name),
      ),
    );
    const again = await upstream.run();

    assert.deepEqual(
      {
        loaded: multiset(loadedRows(upstream.directory, layouts)),
        again: again.map(({ count, deleted }) => ({ count, deleted })),
      },
      {
        loaded: multiset(upstreamRows(upstream.path, layouts)),
        again: [{ count: 0, deleted: 0 }],
      },
    );
  }

  toString = () => 'sync';
}

const keyedTable: fc.Arbitrary<KeyedTable> = fc.record({
  journal: fc.constantFrom('delete' as const, 'wal' as const),
  key: fc.constantFrom(
    'integer' as const,
    'text' as const,
    'composite' as const,
  ),
  values: fc
    .uniqueArray(
      fc.constantFrom(...columnNames.filter((name) => name !== 'k')),
      {
        minLength: 1,
        maxLength: 2,
        selector: (name) => name.toLowerCase(),
      },
    )
    .chain((names) =>
      fc.tuple(
        ...names.map((name) =>
          fc.record({
            name: fc.constant(name),
            declaredType: fc.constantFrom(...declaredTypes),
            notNull: fc.boolean(),
          }),
        ),
      ),
    ),
});

// A small pool of keys of one class each, so updates and deletes meet rows
// that exist.
const keys: Readonly<Record<KeyedTable['key'], fc.Arbitrary<Key>>> = {
  integer: fc.integer({ min: 1, max: 5 }).map((key) => [BigInt(key)]),
  text: fc.constantFrom('k1', 'k2', 'k3', 'k4', 'k5').map((key) => [key]),
  composite: fc.tuple(
    fc.integer({ min: 1, max: 3 }).map((key) => BigInt(key)),
    fc.constantFrom('x', 'y'),
  ),
};

test('after any sequence of inserts, updates and deletes, a snapshot copy of a keyed table equals the table, and a sync with no change writes nothing', async (t) => {
  await fc.assert(
    fc.property(
      keyedTable.chain((table) =>
        fc.record({
          table: fc.constant(table),
          commands: fc.commands(
            [
              fc
                .tuple(
                  keys[table.key],
                  fc.tuple(
                    ...table.values.map(({ notNull }) => value(notNull)),
                  ),
                )
                .map(([key, cells]) => new Upsert(key, cells)),
              keys[table.key].map((key) => new Delete(key)),
              fc.constant(new Sync()),
            ],
            { maxCommands: 12 },
          ),
        }),
      ),
      async ({ table, commands }) => {
        await using scratch = await new TemporaryFiles().directory(
          'elt-sqlite-',
        );
        const path = join(scratch.path, 'upstream.db');
        using writer = open(path);
        writer.exec(`PRAGMA journal_mode = ${table.journal}`);
        const key =
          table.key === 'integer'
            ? '"k" INTEGER PRIMARY KEY'
            : table.key === 'text'
              ? '"k" TEXT PRIMARY KEY'
              : '"k" INTEGER, "j" TEXT';
        writer.exec(
          `CREATE TABLE "t" (${key}, ${table.values
            .map(
              ({ name, declaredType, notNull }) =>
                `${quoted(name)} ${declaredType}${notNull ? ' NOT NULL' : ''}`,
            )
            .join(
              ', ',
            )}${table.key === 'composite' ? ', PRIMARY KEY ("k", "j")) WITHOUT ROWID' : ')'}`,
        );
        const loading = await pipeline(
          new SQLiteSource({ path, name: 'shop' }),
          scratch.path,
          t.signal,
          snapshot,
        );

        await fc.asyncModelRun(
          () => ({
            model: {},
            real: {
              table,
              writer,
              path,
              directory: scratch.path,
              run: () => loading.run(),
            },
          }),
          [...commands, new Sync()],
        );
      },
    ),
  );
});

test('a NULL that appears in a key that held none takes the key from the stream, so its incremental copy fails alone as config until the host changes it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("k" TEXT PRIMARY KEY, "v");
       INSERT INTO "t" VALUES ('a', 1)`,
    );
  }
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    snapshot,
  );
  await loading.run();
  {
    using upstream = open(path);
    upstream.exec(`INSERT INTO "t" VALUES (NULL, 2)`);
  }

  const error = await loading.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, failures }) => [
      copy.from.name,
      failures.map(({ error, failureType }) => [String(error), failureType]),
    ]),
    [['t', [['TypeError: Stream t does not support incremental', 'config']]]],
  );
});

test('the fields of a NUMERIC column and of a NOT NULL column that hold cells of every class are written out: a number main field, typed side fields, and a main field that turns nullable when a cell goes to a side field', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("n" NUMERIC, "s" TEXT NOT NULL);
       INSERT INTO "t" VALUES (1, 'a'), (2.5, x'00'), (9223372036854775807, 'b'),
         (9e999, 'c'), ('text', 'd'), (x'01', 'e'), (CAST(x'ff' AS TEXT), 'f')`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    Object.fromEntries(
      Object.entries(streams[0]?.jsonSchema.properties ?? {}).map(
        ([name, { description: _, ...field }]) => [name, field],
      ),
    ),
    {
      n: { type: ['number', 'null'] },
      n_integer: { type: ['string', 'null'], format: 'int64' },
      n_real: { type: ['string', 'null'] },
      n_text: { type: ['string', 'null'] },
      n_blob: { type: ['string', 'null'], contentEncoding: 'base64' },
      n_malformed: { type: ['string', 'null'], contentEncoding: 'base64' },
      s: { type: ['string', 'null'] },
      s_blob: { type: ['string', 'null'], contentEncoding: 'base64' },
    },
  );
});

test('a key field holds no NULL in the schema, whatever class its key column takes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "r" ("k" REAL PRIMARY KEY, "v");
       CREATE TABLE "b" ("k" BLOB PRIMARY KEY, "v");
       CREATE TABLE "l" ("k" INTEGER, "v", PRIMARY KEY ("k")) WITHOUT ROWID;
       CREATE TABLE "c" ("K" TEXT PRIMARY KEY, "v");
       INSERT INTO "r" VALUES (1.5, 1);
       INSERT INTO "b" VALUES (x'01', 1);
       INSERT INTO "l" VALUES (9223372036854775807, 1);
       INSERT INTO "c" VALUES ('A', 1), ('a', 2)`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    streams.map(({ name, primaryKey, jsonSchema }) => {
      const { description: _, ...key } =
        jsonSchema.properties?.[primaryKey[0] ?? ''] ?? {};
      return { name, primaryKey, key };
    }),
    [
      {
        name: 'b',
        primaryKey: ['k'],
        key: { type: 'string', contentEncoding: 'base64' },
      },
      { name: 'c', primaryKey: ['K'], key: { type: 'string' } },
      {
        name: 'l',
        primaryKey: ['k'],
        key: { type: 'string', format: 'int64' },
      },
      { name: 'r', primaryKey: ['k'], key: { type: 'number' } },
    ],
  );
});

// Pins backlog #9417: elt-sqlite stores a number field in a REAL column,
// where SQLite keeps -0 as 0. When #9417 is fixed, this test fails and its
// expectation becomes -0.
test('a -0 in a main number field loads as 0 in elt-sqlite, and as -0 in a real side field', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.prepare(`CREATE TABLE "t" ("i" INTEGER, "m" NUMERIC, "x")`).run();
    upstream.prepare(`INSERT INTO "t" VALUES (1, ?, ?)`).run(-0, -0);
  }
  const source = new SQLiteSource({ path, name: 'shop' });

  await (await pipeline(source, scratch.path, t.signal, fullRefresh)).run();

  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  const [row] = destination
    .prepare('SELECT "m", "x", "x_real" FROM "t"')
    .all()
    .map((loaded) => ({ ...loaded }));
  assert.deepEqual(
    {
      m: Object.is(row?.m, -0) ? '-0' : row?.m,
      x: row?.x,
      x_real: row?.x_real,
    },
    { m: 0, x: null, x_real: '-0' },
  );
});

// A table t whose columns change between syncs, as an app's migrations change
// them: keyed by "k" INTEGER PRIMARY KEY and copied as a snapshot, or keyless
// and copied in full. It is the model of its commands and their real target.
class Migrating {
  readonly keyed: boolean;
  readonly #writer: ReturnType<typeof open>;
  readonly #path: string;
  readonly #directory: string;
  readonly #loading: Awaited<ReturnType<typeof pipeline>>;
  #columns: GeneratedColumn[];

  constructor(upstream: {
    readonly keyed: boolean;
    readonly writer: ReturnType<typeof open>;
    readonly path: string;
    readonly directory: string;
    readonly loading: Awaited<ReturnType<typeof pipeline>>;
    readonly columns: readonly GeneratedColumn[];
  }) {
    this.keyed = upstream.keyed;
    this.#writer = upstream.writer;
    this.#path = upstream.path;
    this.#directory = upstream.directory;
    this.#loading = upstream.loading;
    this.#columns = [...upstream.columns];
  }

  get columns(): readonly GeneratedColumn[] {
    return this.#columns;
  }

  holds(name: string): boolean {
    return this.#columns.some(
      (column) => column.name.toLowerCase() === name.toLowerCase(),
    );
  }

  add(column: GeneratedColumn, fallback: string | null): void {
    this.#writer.exec(
      `ALTER TABLE "t" ADD COLUMN ${quoted(column.name)} ${column.declaredType}${fallback === null ? '' : ` NOT NULL DEFAULT ${fallback}`}`,
    );
    this.#columns.push(column);
  }

  drop(name: string): void {
    this.#writer.exec(`ALTER TABLE "t" DROP COLUMN ${quoted(name)}`);
    this.#columns = this.#columns.filter((column) => column.name !== name);
  }

  rename(from: string, to: string): void {
    this.#writer.exec(
      `ALTER TABLE "t" RENAME COLUMN ${quoted(from)} TO ${quoted(to)}`,
    );
    this.#columns = this.#columns.map((column) =>
      column.name === from ? { ...column, name: to } : column,
    );
  }

  // Writes a row of the cells, a NULL where the column allows one and the
  // row asks for it: a keyed table replaces the row of the key.
  write(key: bigint, cells: readonly Cell[], nulls: readonly boolean[]): void {
    const row = this.#columns.map((column, index) =>
      !column.notNull && nulls[index] === true ? null : (cells[index] ?? 0),
    );
    const names = [
      ...(this.keyed ? ['k'] : []),
      ...this.#columns.map(({ name }) => name),
    ];
    const values = [...(this.keyed ? [key] : []), ...row];
    this.#writer
      .prepare(
        `INSERT OR REPLACE INTO "t" (${names.map(quoted).join(', ')}) VALUES (${values
          .map((cell) =>
            cell !== null && typeof cell === 'object' && 'malformed' in cell
              ? 'CAST(? AS TEXT)'
              : '?',
          )
          .join(', ')})`,
      )
      .run(
        ...values.map((cell) =>
          cell !== null && typeof cell === 'object' && 'malformed' in cell
            ? cell.malformed
            : cell,
        ),
      );
  }

  delete(key: bigint): void {
    this.#writer
      .prepare(`DELETE FROM "t" WHERE ${this.keyed ? '"k"' : '_rowid_'} = ?`)
      .run(key);
  }

  // Syncs, then compares what loaded with what the table holds now.
  async sync(): Promise<void> {
    await this.#loading.run();
    const columns = [
      ...(this.keyed ? [{ name: 'k', declaredType: 'INTEGER' }] : []),
      ...this.#columns,
    ];
    const layouts = layout(
      columns,
      heldKinds(
        this.#path,
        columns.map(({ name }) => name),
      ),
    );
    assert.deepEqual(
      multiset(loadedRows(this.#directory, layouts)),
      multiset(upstreamRows(this.#path, layouts)),
    );
  }
}

// Newer SQLite refuses to add, drop or rename a column named after a rowid
// alias ("cannot add rowid alias", "cannot drop rowid alias"), so the
// shape-change commands leave those names alone; a table may still be created
// with them.
const rowidAlias = (name: string) =>
  ['rowid', '_rowid_', 'oid'].includes(name.toLowerCase());

class AddColumn implements fc.AsyncCommand<Migrating, Migrating> {
  readonly #column: GeneratedColumn;
  readonly #fallback: string | null;

  constructor(column: GeneratedColumn, fallback: string | null) {
    this.#column = column;
    this.#fallback = fallback;
  }

  check = (model: Readonly<Migrating>) =>
    !rowidAlias(this.#column.name) && !model.holds(this.#column.name);

  async run(_model: Migrating, table: Migrating): Promise<void> {
    table.add(this.#column, this.#fallback);
  }

  toString = () =>
    `add ${this.#column.name} ${this.#column.declaredType}${this.#fallback === null ? '' : ` NOT NULL DEFAULT ${this.#fallback}`}`;
}

// SQLite drops no column of a table that has no other.
class DropColumn implements fc.AsyncCommand<Migrating, Migrating> {
  readonly #name: string;

  constructor(name: string) {
    this.#name = name;
  }

  check = (model: Readonly<Migrating>) =>
    !rowidAlias(this.#name) &&
    model.columns.some(({ name }) => name === this.#name) &&
    (model.keyed || model.columns.length > 1);

  async run(_model: Migrating, table: Migrating): Promise<void> {
    table.drop(this.#name);
  }

  toString = () => `drop ${this.#name}`;
}

class RenameColumn implements fc.AsyncCommand<Migrating, Migrating> {
  readonly #from: string;
  readonly #to: string;

  constructor(from: string, to: string) {
    this.#from = from;
    this.#to = to;
  }

  check = (model: Readonly<Migrating>) =>
    !rowidAlias(this.#from) &&
    !rowidAlias(this.#to) &&
    model.columns.some(({ name }) => name === this.#from) &&
    !model.holds(this.#to);

  async run(_model: Migrating, table: Migrating): Promise<void> {
    table.rename(this.#from, this.#to);
  }

  toString = () => `rename ${this.#from} to ${this.#to}`;
}

class WriteRow implements fc.AsyncCommand<Migrating, Migrating> {
  readonly #key: bigint;
  readonly #cells: readonly Cell[];
  readonly #nulls: readonly boolean[];

  constructor(key: bigint, cells: readonly Cell[], nulls: readonly boolean[]) {
    this.#key = key;
    this.#cells = cells;
    this.#nulls = nulls;
  }

  check = () => true;

  async run(_model: Migrating, table: Migrating): Promise<void> {
    table.write(this.#key, this.#cells, this.#nulls);
  }

  toString = () => `write ${this.#key}`;
}

class DeleteRow implements fc.AsyncCommand<Migrating, Migrating> {
  readonly #key: bigint;

  constructor(key: bigint) {
    this.#key = key;
  }

  check = () => true;

  async run(_model: Migrating, table: Migrating): Promise<void> {
    table.delete(this.#key);
  }

  toString = () => `delete ${this.#key}`;
}

class SyncMigrating implements fc.AsyncCommand<Migrating, Migrating> {
  check = () => true;

  async run(_model: Migrating, table: Migrating): Promise<void> {
    await table.sync();
  }

  toString = () => 'sync';
}

const rowKey = fc.integer({ min: 1, max: 5 }).map(BigInt);

test('after any sequence of added, dropped and renamed columns and changed rows, the next sync of a keyed or a keyless table equals the table', async (t) => {
  await fc.assert(
    fc.property(
      fc.constantFrom(true, false),
      keyedTable,
      fc.commands(
        [
          fc
            .record({
              name: fc.constantFrom(...columnNames),
              declaredType: fc.constantFrom(...declaredTypes),
              fallback: fc.option(
                fc.constantFrom(
                  '0',
                  '-1.5',
                  "'x'",
                  "x'00'",
                  '9223372036854775807',
                  '9e999',
                ),
              ),
            })
            .map(
              ({ name, declaredType, fallback }) =>
                new AddColumn(
                  { name, declaredType, notNull: fallback !== null },
                  fallback,
                ),
            ),
          fc.constantFrom(...columnNames).map((name) => new DropColumn(name)),
          fc
            .tuple(
              fc.constantFrom(...columnNames),
              fc.constantFrom(...columnNames),
            )
            .map(([from, to]) => new RenameColumn(from, to)),
          fc
            .tuple(
              rowKey,
              fc.array(value(true), {
                minLength: columnNames.length,
                maxLength: columnNames.length,
              }),
              fc.array(fc.boolean(), {
                minLength: columnNames.length,
                maxLength: columnNames.length,
              }),
            )
            .map(([key, cells, nulls]) => new WriteRow(key, cells, nulls)),
          rowKey.map((key) => new DeleteRow(key)),
          fc.constant(new SyncMigrating()),
        ],
        { maxCommands: 12 },
      ),
      async (keyed, { journal, values }, commands) => {
        await using scratch = await new TemporaryFiles().directory(
          'elt-sqlite-',
        );
        const path = join(scratch.path, 'upstream.db');
        using writer = open(path);
        writer.exec(`PRAGMA journal_mode = ${journal}`);
        writer.exec(
          `CREATE TABLE "t" (${[
            ...(keyed ? ['"k" INTEGER PRIMARY KEY'] : []),
            ...values.map(
              ({ name, declaredType, notNull }) =>
                `${quoted(name)} ${declaredType}${notNull ? ' NOT NULL' : ''}`,
            ),
          ].join(', ')})`,
        );
        const table = new Migrating({
          keyed,
          writer,
          path,
          directory: scratch.path,
          loading: await pipeline(
            new SQLiteSource({ path, name: 'shop' }),
            scratch.path,
            t.signal,
            keyed ? snapshot : fullRefresh,
          ),
          columns: values,
        });
        await table.sync();

        await fc.asyncModelRun(
          () => ({ model: table, real: table }),
          [...commands, new SyncMigrating()],
        );
      },
    ),
  );
});

test('a column dropped and added again with another type between two syncs of a keyed table loads equal to the table, though its stored text does not fit the new type', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  using writer = open(path);
  writer.exec(
    'PRAGMA journal_mode = delete; CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "B" , "a" VARCHAR(5))',
  );
  const columns = [
    { name: 'B', declaredType: '', notNull: false },
    { name: 'a', declaredType: 'VARCHAR(5)', notNull: false },
  ];
  const table = new Migrating({
    keyed: true,
    writer,
    path,
    directory: scratch.path,
    loading: await pipeline(
      new SQLiteSource({ path, name: 'shop' }),
      scratch.path,
      t.signal,
      snapshot,
    ),
    columns,
  });
  table.write(1n, [null, 1.5], [true, false]);
  await table.sync();
  table.drop('a');
  table.add({ name: 'a', declaredType: 'INTEGER', notNull: false }, null);

  await table.sync();
});

test('a table dropped between syncs fails its copy alone as config, and the copy of a table that stays loads', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "gone" ("n"); CREATE TABLE "t" ("n");
       INSERT INTO "gone" VALUES (1); INSERT INTO "t" VALUES (1)`,
    );
  }
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
  );
  await loading.run();
  {
    using upstream = open(path);
    upstream.exec(`DROP TABLE "gone"; INSERT INTO "t" VALUES ('two')`);
  }

  const error = await loading.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  const layouts = layout(
    [{ name: 'n', declaredType: '' }],
    heldKinds(path, ['n']),
  );
  assert.deepEqual(
    {
      failures: error.results
        .map(({ copy, failures }) => [
          copy.from.name,
          failures.map(({ error, failureType }) => [
            String(error),
            failureType,
          ]),
        ])
        .sort(byText),
      loaded: multiset(loadedRows(scratch.path, layouts)),
    },
    {
      failures: [
        ['gone', [['TypeError: Unknown stream: gone', 'config']]],
        ['t', []],
      ],
      loaded: multiset(upstreamRows(path, layouts)),
    },
  );
});

test('a side field whose last cell is gone drops its column on the next sync, which fails nothing', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "n" INTEGER);
       INSERT INTO "t" VALUES (1, 5), (2, 'x')`,
    );
  }
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    snapshot,
  );
  await loading.run();
  {
    using upstream = open(path);
    upstream.exec(`DELETE FROM "t" WHERE "k" = 2`);
  }

  await loading.run();

  const columns = [
    { name: 'k', declaredType: 'INTEGER' },
    { name: 'n', declaredType: 'INTEGER' },
  ];
  const layouts = layout(
    columns,
    heldKinds(
      path,
      columns.map(({ name }) => name),
    ),
  );
  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    {
      fields: destination
        .prepare(`SELECT name FROM pragma_table_info('t') WHERE name LIKE 'n%'`)
        .all()
        .map(({ name }) => name),
      loaded: multiset(loadedRows(scratch.path, layouts)),
    },
    {
      fields: ['n'],
      loaded: multiset(upstreamRows(path, layouts)),
    },
  );
});

test('a watch of the file is one change signal over every selected stream, checked each second, whose gauge opens the file at its first check, so a file missing then is a change, and its return is another', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "a" ("n"); CREATE TABLE "b" ("k" INTEGER PRIMARY KEY)`,
    );
  }
  const source = new SQLiteSource({ path, name: 'shop' });
  const { streams } = await source.discover({ signal: t.signal });
  await rm(path);

  const signals = [...source.changeSignals(streams)];
  const controller = new AbortController();
  const checks = new ChangeWatcher(
    signals.map(({ gauge }) => gauge),
    { interval: 1, timeout: 5_000, clock: globalThis },
  ).watch(AbortSignal.any([controller.signal, t.signal]));
  try {
    const check = async () => {
      const { value } = await checks.next();
      assert.ok(value, 'the watch ended');
      return [...value.values()].map((outcome) =>
        outcome.state === 'failed' ? String(outcome.error) : outcome.state,
      );
    };
    const missing = await check();
    {
      using upstream = open(path);
      upstream.exec(`CREATE TABLE "a" ("n")`);
    }
    const back = await check();

    assert.deepEqual(
      {
        signals: signals.map(({ streams, interval, timeout }) => ({
          streams: streams.map(({ name }) => name).sort(),
          interval,
          timeout,
        })),
        checks: [missing, back],
      },
      {
        signals: [{ streams: ['a', 'b'], interval: 1000, timeout: 1000 }],
        checks: [['changed'], ['changed']],
      },
    );
  } finally {
    controller.abort();
    await checks.return();
    // The pipeline owns the gauges of a watch, and a test that reads them owns
    // them in its place.
    for (const { gauge } of signals)
      if (isDisposable(gauge)) gauge[Symbol.dispose]();
  }
});

test('a watch whose file is gone by its first check runs a pass, which records a config failure that names the path', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(`CREATE TABLE "t" ("n")`);
  }
  // The watch discovers the file before it asks for its signals, and a gauge
  // that has the file open still reads it once it is removed: only a file
  // removed between the two is missing at the first check.
  class RemovedAfterDiscovery extends SQLiteSource {
    override changeSignals(
      ...given: Parameters<SQLiteSource['changeSignals']>
    ) {
      rmSync(path);
      return super.changeSignals(...given);
    }
  }
  const watching = await pipeline(
    new RemovedAfterDiscovery({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
  );
  const controller = new AbortController();
  const passes = watching.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  const pass = passes.next();
  try {
    // The history, not the pass: a check that fails records an attempt too,
    // and gives no pass.
    const recorded = await waitFor(
      () => {
        const failed = attempts(scratch.path).filter(
          ({ status }) => status === 'failed',
        );
        assert.ok(failed.length > 0, 'no failure is recorded');
        return failed;
      },
      { signal: t.signal, interval: 10 },
    );

    assert.deepEqual(recorded, [
      {
        status: 'failed',
        failure_type: 'config',
        error: `The SQLite database at ${JSON.stringify(path)} is not there. Check the path the source reads.`,
      },
    ]);
  } finally {
    controller.abort();
    await pass;
    await passes.return(undefined);
  }
});

test(
  'a watch whose file is replaced by one this process may not read runs a pass, which records a config failure, and a readable file in its place is loaded',
  {
    skip:
      (process.platform === 'win32' && 'Windows has no file modes') ||
      (process.getuid?.() === 0 && 'the system refuses root no file'),
  },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
    const path = join(scratch.path, 'upstream.db');
    const denied = join(scratch.path, 'denied.db');
    const readable = join(scratch.path, 'readable.db');
    for (const [file, n] of [
      [path, 1],
      [denied, 2],
      [readable, 3],
    ] as const) {
      using upstream = open(file, { journal: new RollbackJournal() });
      upstream.exec(
        `CREATE TABLE "t" ("n" INTEGER); INSERT INTO "t" VALUES (${n})`,
      );
    }
    await chmod(denied, 0o000);
    const clock = createClock();
    const watching = await pipeline(
      new SQLiteSource({ path, name: 'shop' }),
      scratch.path,
      t.signal,
      fullRefresh,
      clock,
    );
    const controller = new AbortController();
    const passes = watching.watch({
      signal: AbortSignal.any([controller.signal, t.signal]),
    });
    // Asked for together, so the watch goes on after each pass.
    const asked = [passes.next(), passes.next(), passes.next()];
    // The history, not the passes: a check that fails records an attempt too,
    // and gives no pass.
    const recorded = (count: number) =>
      waitFor(
        async () => {
          await clock.tickAsync(1000);
          const ended = attempts(scratch.path).filter(
            ({ status }) => status === 'succeeded' || status === 'failed',
          );
          assert.ok(ended.length >= count, `${ended.length} attempts ended`);
          return ended;
        },
        { signal: t.signal, interval: 10 },
      );
    try {
      await recorded(1);
      await rename(denied, path);
      await recorded(2);
      await rename(readable, path);
      const ended = await recorded(3);

      using out = open(join(scratch.path, 'out.sqlite'), { readOnly: true });
      assert.deepEqual(
        {
          ended,
          loaded: out
            .prepare('SELECT "n" FROM "t"')
            .all()
            .map(({ n }) => n),
        },
        {
          ended: [
            { status: 'succeeded', failure_type: null, error: null },
            {
              status: 'failed',
              failure_type: 'config',
              error: `The SQLite database at ${JSON.stringify(path)} cannot be read: the system denies this process access to it, or to a folder on its path. Give the process read access.`,
            },
            { status: 'succeeded', failure_type: null, error: null },
          ],
          loaded: [3],
        },
      );
    } finally {
      controller.abort();
      await Promise.all(asked);
      await passes.return(undefined);
    }
  },
);

const isDisposable = (value: object): value is Disposable =>
  Symbol.dispose in value;

// The rows each pass of a watch of the file's one keyed table loads: the
// first pass, a pass after write changes the file, and none past the next
// check, when nothing changed.
async function watchedPasses(
  path: string,
  directory: string,
  write: () => void,
  signal: AbortSignal,
): Promise<number[]> {
  const clock = createClock();
  const watching = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    directory,
    signal,
    snapshot,
    clock,
  );
  const controller = new AbortController();
  const counts: number[] = [];
  const passes = watching.watch({
    // A pass that never comes ends the watch, so the assertion fails.
    signal: AbortSignal.any([controller.signal, signal]),
  });
  for (let next = passes.next(); ;) {
    const pass = await next;
    if (pass.done) break;
    assert.equal(pass.value.kind, 'pass');
    counts.push(pass.value.outcomes[0]?.count ?? -1);
    // Pulled before the clock moves, so a pass with no change shows.
    next = passes.next();
    if (controller.signal.aborted) continue;
    // The check is due once the watch waits for it.
    await waitFor(() => assert.ok(clock.countTimers() > 0), {
      signal,
      interval: 1,
    });
    if (counts.length === 1) {
      write();
      await clock.tickAsync(1000);
    } else {
      // Past the next check: a pass with no change would show.
      await clock.tickAsync(1500);
      await waitFor(() => assert.ok(clock.countTimers() > 0), {
        signal,
        interval: 1,
      });
      controller.abort();
    }
  }
  return counts;
}

test('a watch runs a pass after another connection writes the file, and none while nothing changes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "n");
       INSERT INTO "t" VALUES (1, 'a'), (2, 'b')`,
    );
  }

  const counts = await watchedPasses(
    path,
    scratch.path,
    () => {
      using writer = open(path);
      writer.exec(`INSERT INTO "t" VALUES (3, 'c')`);
    },
    t.signal,
  );

  assert.deepEqual(counts, [2, 1]);
});

test('a watch wakes on a commit in WAL mode while the writer keeps its connection, and so its WAL, open', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  using writer = open(path);
  writer.exec(
    `PRAGMA journal_mode = WAL;
     CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "n");
     INSERT INTO "t" VALUES (1, 'a'), (2, 'b')`,
  );

  const counts = await watchedPasses(
    path,
    scratch.path,
    () => writer.exec(`INSERT INTO "t" VALUES (3, 'c')`),
    t.signal,
  );

  assert.deepEqual(counts, [2, 1]);
});

// A host's process with a heap far smaller than the store: it discovers the
// file, writes each stream's fields to stdout, and runs RUNS passes of every
// stream in the sync modes it is given. It loads the source from this
// package's folder, where its dependencies resolve. A full pass streams in
// 16 MB and a snapshot pass in 24; a read that only holds the 60,000 rows of
// 1 KB at once runs out of 64 MB, so 48 fails a held set clearly and leaves a
// streamed pass twice what it needs.
const smallHeap = '--max-old-space-size=48';
const hostPass = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Connection, Copy, Pipeline } = await import('@eltjs/elt');
  const { SQLiteDestination, SQLiteSyncHistory, warehouse } = await import('@eltjs/elt-sqlite');
  const { open } = await import('@zukhruf/sqlite-open');
  const { SQLiteSource } = await import(process.env.SOURCE);
  const source = new SQLiteSource({ path: process.env.UPSTREAM, name: 'large' });
  const { streams } = await source.discover({ signal: AbortSignal.timeout(60_000) });
  process.stdout.write(JSON.stringify(Object.fromEntries(
    streams.map((stream) => [stream.name, Object.keys(stream.jsonSchema.properties)]),
  )));
  const destination = new SQLiteDestination({ path: process.env.OUT + '/out.sqlite' });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  for (let run = 0; run < Number(process.env.RUNS); run += 1)
    await new Pipeline({ admission: new SemaphoreSlim(1), clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'sqlite',
          source,
          destination,
          steps: streams.map((stream) => new Copy(stream, destination.table(stream.name), {
            id: stream.name,
            syncMode: process.env.SYNC_MODE,
            destinationSyncMode: process.env.DESTINATION_SYNC_MODE,
          })),
        }),
      ],
    }).run();
`;

test('a full refresh of a keyless table of 60,000 rows of 1 KB holds one row at a time, so it loads in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("n" INTEGER, "v" TEXT);
       WITH RECURSIVE "row"("n") AS (
         SELECT 1 UNION ALL SELECT "n" + 1 FROM "row" WHERE "n" < 60000
       )
       INSERT INTO "t" SELECT "n", hex(randomblob(500)) FROM "row"`,
    );
  }

  const run = spawnSync(
    process.execPath,
    [smallHeap, '--input-type=module', '-e', hostPass],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(join(import.meta.dirname, 'sqlite-source.ts'))
          .href,
        UPSTREAM: path,
        OUT: scratch.path,
        RUNS: '1',
        SYNC_MODE: 'full_refresh',
        DESTINATION_SYNC_MODE: 'overwrite',
      },
      encoding: 'utf8',
      timeout: 120_000,
    },
  );

  // V8 names a heap limit it reached in the first lines it writes.
  assert.equal(
    run.status,
    0,
    `${run.signal ?? ''} ${run.error?.message ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    {
      ...destination
        .prepare(
          'SELECT count(*) AS "rows", sum(length("v")) AS "text" FROM "t"',
        )
        .get(),
    },
    { rows: 60_000, text: 60_000_000 },
  );
});

test('a snapshot copy of a keyed table of 60,000 rows of 1 KB holds one row at a time on its first sync and on a sync with no change, so both load in a small heap', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "v" TEXT);
       WITH RECURSIVE "row"("n") AS (
         SELECT 1 UNION ALL SELECT "n" + 1 FROM "row" WHERE "n" < 60000
       )
       INSERT INTO "t" SELECT "n", hex(randomblob(500)) FROM "row"`,
    );
  }

  const run = spawnSync(
    process.execPath,
    [smallHeap, '--input-type=module', '-e', hostPass],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(join(import.meta.dirname, 'sqlite-source.ts'))
          .href,
        UPSTREAM: path,
        OUT: scratch.path,
        RUNS: '2',
        SYNC_MODE: 'incremental',
        DESTINATION_SYNC_MODE: 'append_dedup',
      },
      encoding: 'utf8',
      timeout: 120_000,
    },
  );

  assert.equal(
    run.status,
    0,
    `${run.signal ?? ''} ${run.error?.message ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    {
      ...destination
        .prepare(
          'SELECT count(*) AS "rows", count(DISTINCT "k") AS "keys", sum(length("v")) AS "text" FROM "t"',
        )
        .get(),
    },
    { rows: 60_000, keys: 60_000, text: 60_000_000 },
  );
});

test("discovery's scan of a table whose TEXT totals far more than the heap, half of it bytes that are not UTF-8, holds none of the table", async () => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    // 240 MB of TEXT, five times the heap. Every other cell starts with 0xFF,
    // which no UTF-8 holds, so discovery reads that cell again as bytes.
    upstream.exec(
      `CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "v" TEXT);
       WITH RECURSIVE "row"("n") AS (
         SELECT 1 UNION ALL SELECT "n" + 1 FROM "row" WHERE "n" < 60000
       )
       INSERT INTO "t" SELECT "n", CASE "n" % 2
         WHEN 0 THEN hex(randomblob(2000))
         ELSE CAST(x'ff' || randomblob(3999) AS TEXT)
       END FROM "row"`,
    );
  }

  const run = spawnSync(
    process.execPath,
    [smallHeap, '--input-type=module', '-e', hostPass],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        SOURCE: pathToFileURL(join(import.meta.dirname, 'sqlite-source.ts'))
          .href,
        UPSTREAM: path,
        OUT: scratch.path,
        RUNS: '0',
      },
      encoding: 'utf8',
      timeout: 120_000,
    },
  );

  assert.equal(
    run.status,
    0,
    `${run.signal ?? ''} ${run.error?.message ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  assert.deepEqual(JSON.parse(run.stdout), { t: ['k', 'v', 'v_malformed'] });
});

test('a file that is not there, that this process may not read, or that is not a SQLite database fails its own connection as config, with an error that names the file and what to fix, and the other connections load', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  // Each file holds one table named after what happens to the file.
  const path = (table: string) => join(scratch.path, `${table}.db`);
  const tables = ['missing', 'denied', 'text', 'readable'];
  for (const table of tables) {
    using upstream = open(path(table));
    upstream.exec(
      `CREATE TABLE ${quoted(table)} ("n" INTEGER); INSERT INTO ${quoted(table)} VALUES (1)`,
    );
  }
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'out.sqlite') }),
  );
  const connections = await Promise.all(
    tables.map(async (name) => {
      const source = new SQLiteSource({ path: path(name), name });
      const { streams } = await source.discover({ signal: t.signal });
      return new Connection({
        name,
        source,
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: `${source.identity}/${stream.name}`,
              ...fullRefresh,
            }),
        ),
      });
    }),
  );
  await rm(path('missing'));
  await chmod(path('denied'), 0);
  await writeFile(path('text'), 'name,amount\nrent,1200\n');
  try {
    await readFile(path('denied'));
    t.skip('this process reads a file of mode 000, as root does');
    return;
  } catch (error) {
    if (!Error.isError(error) || !('code' in error) || error.code !== 'EACCES')
      throw error;
  }

  const error = await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections,
    admission: new SemaphoreSlim(1),
  })
    .run()
    .then(
      () => assert.fail('the run resolved'),
      (error: unknown) => error,
    );

  assert.ok(error instanceof PipelineError, String(error));
  using out = open(join(scratch.path, 'out.sqlite'), { readOnly: true });
  assert.deepEqual(
    {
      failures: error.results
        .map(({ copy, failures }) => [
          copy.from.name,
          failures.map(({ error, failureType }) => [
            String(error),
            failureType,
          ]),
        ])
        .sort(byText),
      loaded: out
        .prepare('SELECT "n" FROM "readable"')
        .all()
        .map(({ n }) => n),
    },
    {
      failures: [
        [
          'denied',
          [
            [
              `SQLiteUnavailableError: The SQLite database at "${path('denied')}" cannot be read: the system denies this process access to it, or to a folder on its path. Give the process read access.`,
              'config',
            ],
          ],
        ],
        [
          'missing',
          [
            [
              `SQLiteUnavailableError: The SQLite database at "${path('missing')}" is not there. Check the path the source reads.`,
              'config',
            ],
          ],
        ],
        ['readable', []],
        [
          'text',
          [
            [
              `SQLiteUnavailableError: The file at "${path('text')}" is not a SQLite database. Give the source the path of a SQLite database.`,
              'config',
            ],
          ],
        ],
      ],
      loaded: [1],
    },
  );
});

// Each attempt's status, with each failure of its copies, in order.
function attempts(directory: string) {
  using out = open(join(directory, 'out.sqlite'), { readOnly: true });
  return out
    .prepare(
      `SELECT a.status, a.failure_type, json_extract(f.value, '$.error') AS error
       FROM sync_attempts a JOIN extraction_coverage c USING (attempt_id)
       LEFT JOIN json_each(c.failures) f ORDER BY attempt_id, f.key`,
    )
    .all()
    .map(({ status, failure_type, error }) => ({
      status,
      failure_type,
      error,
    }));
}

test("a file with a hot journal, left by a writer that stopped in the middle of a write, fails as transient, naming the journal, keeps its bytes and the journal's, and loads its last commit once its app's next open rolls the write back", async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  const writer = join(scratch.path, 'writer.db');
  {
    using app = open(writer, { journal: new RollbackJournal() });
    app.exec(`CREATE TABLE "t" ("n" INTEGER); INSERT INTO "t" VALUES (1)`);
  }
  await copyFile(writer, path);
  const kept: Record<string, string>[] = [];
  // The real clock, except that the run's wait for a retry of a transient
  // failure (5 s and longer, ADR 0043) ends at once, after the app that owns
  // the file opens it, as its next write would, which rolls the hot journal
  // back.
  const clock: PipelineClock = {
    Date: globalThis.Date,
    performance: globalThis.performance,
    clearTimeout: globalThis.clearTimeout,
    setTimeout: (callback: () => void, ms: number) =>
      ms < 5_000
        ? globalThis.setTimeout(callback, ms)
        : globalThis.setTimeout(() => {
            void files(scratch.path).then((held) => {
              kept.push(held);
              using app = open(path, { journal: new RollbackJournal() });
              app.prepare('SELECT count(*) FROM "t"').get();
              callback();
            });
          }, 0),
  };
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
    clock,
  );
  // A writer that spills its pages to the file before it commits, copied with
  // its journal at that moment: a file whose writer stopped mid-write.
  {
    using app = open(writer, { journal: new RollbackJournal() });
    app.exec(
      `PRAGMA cache_size = 1; BEGIN;
       WITH RECURSIVE "row"("n") AS (
         SELECT 1 UNION ALL SELECT "n" + 1 FROM "row" WHERE "n" < 2000
       )
       INSERT INTO "t" SELECT randomblob(500) FROM "row"`,
    );
    await copyFile(writer, path);
    await copyFile(`${writer}-journal`, `${path}-journal`);
  }
  const hot = await files(scratch.path);

  await loading.run();

  using out = open(join(scratch.path, 'out.sqlite'), { readOnly: true });
  assert.deepEqual(
    {
      journal: Object.keys(hot),
      kept,
      attempts: attempts(scratch.path),
      loaded: out
        .prepare('SELECT "n" FROM "t"')
        .all()
        .map(({ n }) => n),
    },
    {
      journal: ['upstream.db', 'upstream.db-journal'],
      kept: [hot],
      attempts: [
        {
          status: 'failed',
          failure_type: 'transient',
          error: `The SQLite database at "${path}" has a hot journal at "${path}-journal": a writer stopped in the middle of a write. The source never writes the file, so it reads it again once the app that owns it opens it and rolls the write back.`,
        },
        { status: 'succeeded', failure_type: null, error: null },
      ],
      loaded: [1],
    },
  );
});

test('a file whose app holds it in exclusive locking mode, as a running Chromium does, loads its last commit from a checked copy and keeps its bytes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using app = open(path, { journal: new RollbackJournal() });
    app.exec(`CREATE TABLE "t" ("n" INTEGER); INSERT INTO "t" VALUES (1)`);
  }
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
  );
  using app = open(path, { journal: new RollbackJournal() });
  app.exec(`PRAGMA locking_mode = EXCLUSIVE; INSERT INTO "t" VALUES (2)`);
  const held = await files(scratch.path);

  await loading.run();

  using out = open(join(scratch.path, 'out.sqlite'), { readOnly: true });
  assert.deepEqual(
    {
      files: await files(scratch.path),
      loaded: out
        .prepare('SELECT "n" FROM "t" ORDER BY "n"')
        .all()
        .map(({ n }) => n),
    },
    { files: held, loaded: [1, 2] },
  );
});

// A relation's columns as the file declares them, the hidden columns of a
// virtual table aside: a view's column takes the declared type of the column
// it names, and a computed one none.
function declaredColumns(path: string, relation: string) {
  using upstream = open(path, { readOnly: true });
  return upstream
    .prepare('SELECT name, type FROM pragma_table_info(?)')
    .all(relation)
    .map(({ name, type }) => ({
      name: String(name),
      declaredType: String(type),
    }));
}

test("a view is a stream with no key that loads only in full, also over a keyed table, and its fields take its columns' declared types as a table's do", async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "k" ("id" INTEGER PRIMARY KEY, "n" NUMERIC NOT NULL, "x" TEXT);
       INSERT INTO "k" VALUES (1, 2.5, 'one'), (2, 'two', x'00');
       CREATE VIEW "every k" AS SELECT * FROM "k";
       CREATE VIEW "doubled" AS SELECT "id", "n" * 2 AS "twice" FROM "k" WHERE "id" > 0`,
    );
  }

  const { streams } = await new SQLiteSource({ path, name: 'shop' }).discover({
    signal: t.signal,
  });

  assert.deepEqual(
    streams.map(({ name, primaryKey, supportedSyncModes, jsonSchema }) => ({
      name,
      primaryKey,
      supportedSyncModes,
      fields: Object.fromEntries(
        Object.entries(jsonSchema.properties ?? {}).map(
          ([field, { description: _, ...schema }]) => [field, schema],
        ),
      ),
    })),
    [
      {
        name: 'doubled',
        primaryKey: [],
        supportedSyncModes: ['full_refresh'],
        fields: {
          id: { type: ['string', 'null'], format: 'int64' },
          twice: { type: ['string', 'null'] },
          twice_integer: { type: ['string', 'null'], format: 'int64' },
          twice_real: { type: ['string', 'null'] },
        },
      },
      {
        name: 'every k',
        primaryKey: [],
        supportedSyncModes: ['full_refresh'],
        fields: {
          id: { type: ['string', 'null'], format: 'int64' },
          n: { type: ['number', 'null'] },
          n_text: { type: ['string', 'null'] },
          x: { type: ['string', 'null'] },
          x_blob: { type: ['string', 'null'], contentEncoding: 'base64' },
        },
      },
      {
        name: 'k',
        primaryKey: ['id'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        fields: {
          id: { type: 'string', format: 'int64' },
          n: { type: ['number', 'null'] },
          n_text: { type: ['string', 'null'] },
          x: { type: ['string', 'null'] },
          x_blob: { type: ['string', 'null'], contentEncoding: 'base64' },
        },
      },
    ],
  );
});

test('a full refresh of a view over any rows loads equal to a SELECT * of the view, also of a view that computes a column and filters the rows', async (t) => {
  await fc.assert(
    fc.property(generatedTable, async (table) => {
      await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
      const path = join(scratch.path, 'upstream.db');
      using writer = writeUpstream(path, table);
      const first = quoted(table.columns[0]?.name ?? '');
      writer.exec(
        `CREATE VIEW "everything" AS SELECT * FROM "t";
         CREATE VIEW "computed" AS SELECT *, ${first} || '' AS "again" FROM "t" WHERE typeof(${first}) <> 'blob'`,
      );
      const views = ['everything', 'computed'];
      const layouts = views.map((view) => {
        const columns = declaredColumns(path, view);
        return layout(
          columns,
          heldKinds(
            path,
            columns.map(({ name }) => name),
            view,
          ),
        );
      });

      await (
        await pipeline(
          new SQLiteSource({ path, name: 'shop' }),
          scratch.path,
          t.signal,
          fullRefresh,
        )
      ).run();

      assert.deepEqual(
        views.map((view, at) =>
          multiset(loadedRows(scratch.path, layouts[at] ?? [], view)),
        ),
        views.map((view, at) =>
          multiset(upstreamRows(path, layouts[at] ?? [], view)),
        ),
      );
    }),
    { numRuns: 30 },
  );
});

test('a view loads a TEXT cell whose bytes are not UTF-8 as those bytes in a malformed side field, also one it computes, and a stored U+FFFD as text', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("k" INTEGER PRIMARY KEY, "v" TEXT);
       INSERT INTO "t" VALUES (1, CAST(x'61ff' AS TEXT)), (2, char(65533));
       CREATE VIEW "seen" AS SELECT "k", "v", CAST(x'62ff' AS TEXT) AS "made" FROM "t"`,
    );
  }

  await (
    await pipeline(
      new SQLiteSource({ path, name: 'shop' }),
      scratch.path,
      t.signal,
      fullRefresh,
    )
  ).run();

  using destination = open(join(scratch.path, 'out.sqlite'), {
    readOnly: true,
  });
  assert.deepEqual(
    destination
      .prepare(
        'SELECT "v", "v_malformed", "made", "made_malformed" FROM "seen" ORDER BY "k"',
      )
      .all()
      .map((row) => ({ ...row })),
    [
      {
        v: null,
        v_malformed: Uint8Array.of(0x61, 0xff),
        made: null,
        made_malformed: Uint8Array.of(0x62, 0xff),
      },
      {
        v: '\uFFFD',
        v_malformed: null,
        made: null,
        made_malformed: Uint8Array.of(0x62, 0xff),
      },
    ],
  );
});

test('a view whose table is dropped, or a virtual table whose module this process lacks, fails its copy alone as config, and the other copies load', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "gone" ("n"); CREATE TABLE "t" ("n");
       CREATE VIEW "broken" AS SELECT "n" FROM "gone";
       CREATE VIRTUAL TABLE "notes" USING fts5("body");
       INSERT INTO "gone" VALUES (1); INSERT INTO "t" VALUES (1);
       INSERT INTO "notes" VALUES ('hello')`,
    );
  }
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
  );
  await loading.run();
  // A file whose app registers its own module names it as notes now does;
  // node:sqlite registers none of its own.
  {
    using upstream = open(path, { defensive: false });
    upstream.exec(
      `DROP TABLE "gone";
       PRAGMA writable_schema = ON;
       UPDATE sqlite_schema SET sql = 'CREATE VIRTUAL TABLE "notes" USING appmodule("body")' WHERE name = 'notes';
       PRAGMA writable_schema = OFF;
       INSERT INTO "t" VALUES ('two')`,
    );
  }

  const error = await loading.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  const layouts = layout(
    [{ name: 'n', declaredType: '' }],
    heldKinds(path, ['n']),
  );
  assert.deepEqual(
    {
      failures: error.results
        .map(({ copy, failures }) => [
          copy.from.name,
          failures.map(({ error, failureType }) => [
            String(error),
            failureType,
          ]),
        ])
        .sort(byText),
      loaded: multiset(loadedRows(scratch.path, layouts)),
    },
    {
      failures: [
        ['broken', [['TypeError: Unknown stream: broken', 'config']]],
        ['gone', [['TypeError: Unknown stream: gone', 'config']]],
        ['notes', [['TypeError: Unknown stream: notes', 'config']]],
        ['t', []],
      ],
      loaded: multiset(upstreamRows(path, layouts)),
    },
  );
});

test("a table whose page is corrupt fails the file's discovery with SQLite's corruption error, so no copy loads as if the table were not there", async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  const page = (() => {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "a" ("n"); CREATE TABLE "b" ("n");
       INSERT INTO "a" VALUES (1); INSERT INTO "b" VALUES (1), (2)`,
    );
    return {
      size: Number(upstream.prepare('PRAGMA page_size').get()?.page_size),
      number: Number(
        upstream
          .prepare(`SELECT rootpage FROM sqlite_schema WHERE name = 'b'`)
          .get()?.rootpage,
      ),
    };
  })();
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
  );
  {
    await using file = await openFile(path, 'r+');
    await file.write(
      Buffer.alloc(page.size, 0xff),
      0,
      page.size,
      (page.number - 1) * page.size,
    );
  }

  const error = await loading.run().then(
    () => assert.fail('the run resolved'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  const corrupt = [
    'Error: database disk image is malformed',
    11, // SQLITE_CORRUPT
    'system',
  ];
  assert.deepEqual(
    error.results
      .map(({ copy, failures }) => [
        copy.from.name,
        failures.map(({ error, failureType }) => [
          String(error),
          Error.isError(error) && 'errcode' in error
            ? error.errcode
            : undefined,
          failureType,
        ]),
      ])
      .sort(byText),
    [
      ['a', [corrupt]],
      ['b', [corrupt]],
    ],
  );
});

test('a view that fails as it runs, after it gave rows, fails its own copy as system, and the run settles with the other copies loaded', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE TABLE "t" ("n"); CREATE TABLE "j" ("doc" TEXT);
       CREATE VIEW "parsed" AS SELECT json_extract("doc", '$.a') AS "a" FROM "j";
       INSERT INTO "t" VALUES (1), (2);
       INSERT INTO "j" VALUES ('{"a":1}'), ('{"a":2}')`,
    );
  }
  const loading = await pipeline(
    new SQLiteSource({ path, name: 'shop' }),
    scratch.path,
    t.signal,
    fullRefresh,
  );
  // The app writes a row the view cannot parse after the run discovered the
  // view, so the view's read fails at that row, after the two before it.
  const appWrites = () => {
    using upstream = open(path);
    upstream.exec(`INSERT INTO "j" VALUES ('{not json')`);
  };
  const emitted = new Map<string, number>();
  const settled = (message: unknown) => {
    if (message instanceof CopyProgress && message.status !== 'running')
      emitted.set(message.copy.from.name, message.emitted.count);
  };
  passChannels.start.subscribe(appWrites);
  passChannels.progress.subscribe(settled);
  let error: unknown;
  try {
    error = await loading.run().then(
      () => assert.fail('the run resolved'),
      (error: unknown) => error,
    );
  } finally {
    passChannels.start.unsubscribe(appWrites);
    passChannels.progress.unsubscribe(settled);
  }

  assert.ok(error instanceof PipelineError, String(error));
  const layouts = {
    t: layout([{ name: 'n', declaredType: '' }], heldKinds(path, ['n'])),
    j: layout(declaredColumns(path, 'j'), heldKinds(path, ['doc'], 'j')),
  };
  assert.deepEqual(
    {
      failures: error.results
        .map(({ copy, failures }) => [
          copy.from.name,
          failures.map(({ error, failureType }) => [
            String(error),
            failureType,
          ]),
        ])
        .sort(byText),
      emitted: Object.fromEntries(emitted),
      loaded: {
        t: multiset(loadedRows(scratch.path, layouts.t)),
        j: multiset(loadedRows(scratch.path, layouts.j, 'j')),
      },
    },
    {
      failures: [
        ['j', []],
        ['parsed', [['Error: malformed JSON', 'system']]],
        ['t', []],
      ],
      emitted: { j: 3, parsed: 2, t: 2 },
      loaded: {
        t: multiset(upstreamRows(path, layouts.t)),
        j: multiset(upstreamRows(path, layouts.j, 'j')),
      },
    },
  );
});

test('a full-text index and an R*Tree index are each a stream with no key that loads in full equal to a SELECT * of it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-sqlite-');
  const path = join(scratch.path, 'upstream.db');
  {
    using upstream = open(path);
    upstream.exec(
      `CREATE VIRTUAL TABLE "docs" USING fts5("body", "title");
       INSERT INTO "docs" VALUES ('hello world', 't1'), ('second', NULL),
         (CAST(x'63ff' AS TEXT), 3);
       CREATE VIRTUAL TABLE "boxes" USING rtree("id", "minX", "maxX");
       INSERT INTO "boxes" VALUES (1, 0.5, 2.5), (2, -1, 1)`,
    );
  }
  const source = new SQLiteSource({ path, name: 'shop' });
  const { streams } = await source.discover({ signal: t.signal });
  const relations = ['boxes', 'docs'];
  const layouts = relations.map((relation) => {
    const columns = declaredColumns(path, relation);
    return layout(
      columns,
      heldKinds(
        path,
        columns.map(({ name }) => name),
        relation,
      ),
    );
  });

  await (await pipeline(source, scratch.path, t.signal, fullRefresh)).run();

  assert.deepEqual(
    {
      streams: streams.map(({ name, primaryKey, supportedSyncModes }) => ({
        name,
        primaryKey,
        supportedSyncModes,
      })),
      loaded: relations.map((relation, at) =>
        multiset(loadedRows(scratch.path, layouts[at] ?? [], relation)),
      ),
    },
    {
      streams: relations.map((name) => ({
        name,
        primaryKey: [],
        supportedSyncModes: ['full_refresh'],
      })),
      loaded: relations.map((relation, at) =>
        multiset(upstreamRows(path, layouts[at] ?? [], relation)),
      ),
    },
  );
});
