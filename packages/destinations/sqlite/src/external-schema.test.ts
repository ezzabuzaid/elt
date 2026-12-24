import assert from 'node:assert/strict';
import { join } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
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
  type RuleColumns,
  type RuleResult,
  type RuleValues,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  asOfDefinitions,
  asOfFunctions,
  asOfSelect,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

type Note = { readonly id: string; readonly body: string };

const notesSchema = {
  type: 'object',
  description: 'A note.',
  properties: {
    id: { type: 'string', description: 'Note id.' },
    body: { type: 'string', description: 'Text of the note.' },
  },
  required: ['id', 'body'],
} as const;

// The body of each note in capitals.
class Shout extends UniformRule<Note, RuleColumns, readonly ['id', 'body']> {
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output: RuleColumns = {
    loud: { description: 'The body in capitals.', type: 'text' },
  };
  readonly batch = 10;
  readonly concurrency = 1;
  readonly reads = ['id', 'body'] as const;

  read(row: LoadedRow<'id' | 'body'>) {
    return {
      key: String(row.id),
      input: { id: String(row.id), body: String(row.body) },
    };
  }

  async madeBy() {
    return 'shout-v1';
  }

  async compute(
    inputs: readonly Note[],
  ): Promise<readonly RuleResult<RuleValues<RuleColumns>>[]> {
    return inputs.map(({ body }) => ({ value: { loud: body.toUpperCase() } }));
  }
}

// An import as a host makes it: raw_notes with its reader view notes, and a
// computed dataset loud_notes over the reader view's table.
function notesImport(directory: string) {
  // Notes the test sets before each pass, copied in full each pass.
  let rows: readonly Note[] = [];
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes that the test sets.',
        jsonSchema: notesSchema,
        primaryKey: ['id'],
        snapshot: () => rows,
      },
    },
  });
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'notes.sqlite'),
    }),
  );
  const target = destination.table('notes');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'loud_notes',
        description: 'Each note in capitals.',
        from: [target],
        compute: new Shout(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  // Two passes, so the first position reads rows the second replaced.
  const load = async () => {
    rows = [
      { id: 'n1', body: 'a' },
      { id: 'n2', body: 'b' },
    ];
    await pipeline.run();
    const first = newest(destination);
    rows = [{ id: 'n1', body: 'c' }];
    await pipeline.run();
    return first;
  };
  return { destination, load };
}

function newest(destination: SQLiteDestination): string {
  const positions = destination.positions();
  if ('expired' in positions) assert.fail(positions.expired);
  const position = positions.at(-1);
  if (position === undefined) assert.fail('the file has no position yet');
  return position;
}

// The columns a reader sees of a query.
const columns = (database: DatabaseSync, sql: string) =>
  database
    .prepare(sql)
    .columns()
    .map(({ name }) => name);

// The columns of each relation as a reading of the position shows it.
function readColumns(
  destination: SQLiteDestination,
  position: string,
  relations: readonly string[],
) {
  const reading = destination.reading(position);
  if ('expired' in reading) assert.fail(reading.expired);
  using _reading = reading;
  return relations.map((relation) =>
    columns(reading.sql, `SELECT * FROM "${relation}"`),
  );
}

// The columns of each relation as the views of the position show it, in a
// connection of a host that attaches the import.
function definedColumns(
  destination: SQLiteDestination,
  position: string,
  relations: readonly string[],
) {
  using database = open(':memory:');
  for (const [name, implementation] of Object.entries(asOfFunctions))
    database.function(name, implementation);
  database.prepare('ATTACH ? AS "notes_file"').run(destination.path);
  const definitions = asOfDefinitions(database, {
    schema: 'notes_file',
    position,
    prefix: 'mail',
  });
  if ('expired' in definitions) assert.fail(definitions.expired);
  for (const definition of definitions) database.exec(definition);
  return relations.map((relation) =>
    columns(database, `SELECT * FROM "mail_${relation}"`),
  );
}

const stream = ['id', 'body', 'loaded_at'];
const computed = ['id', 'input_hash', 'rule', 'status', 'error', 'loud'];

test("a copy's reader view shows the stream's fields and loaded_at, and none of the destination's own columns", async () => {
  await using scratch = await new TemporaryFiles().directory('elt-external-');
  const { destination, load } = notesImport(scratch.path);
  await load();

  using database = open(destination.path, { readOnly: true });

  assert.deepEqual(columns(database, 'SELECT * FROM notes'), stream);
});

test("a table and its reader view show the stream's fields and loaded_at as of a position: in a reading, through asOfSelect and through the views of that position or of the newest one", async () => {
  await using scratch = await new TemporaryFiles().directory('elt-external-');
  const { destination, load } = notesImport(scratch.path);
  const first = await load();

  using database = open(destination.path, { readOnly: true });
  database.exec('BEGIN');
  const last = newest(destination);
  const selected = asOfSelect(database, 'notes', first);
  assert.ok(!(selected instanceof Object), JSON.stringify(selected));
  const selectedNewest = asOfSelect(database, 'notes', last);
  assert.ok(
    !(selectedNewest instanceof Object),
    JSON.stringify(selectedNewest),
  );

  assert.deepEqual(
    {
      reading: readColumns(destination, first, ['raw_notes', 'notes']),
      newest: readColumns(destination, last, ['raw_notes', 'notes']),
      select: columns(database, selected),
      selectNewest: columns(database, selectedNewest),
      defined: definedColumns(destination, first, ['raw_notes', 'notes']),
      definedNewest: definedColumns(destination, last, ['raw_notes', 'notes']),
    },
    {
      reading: [stream, stream],
      newest: [stream, stream],
      select: stream,
      selectNewest: stream,
      defined: [stream, stream],
      definedNewest: [stream, stream],
    },
  );
});

test("a computed dataset's view shows the rule's columns now and as of a position, and so does its table as of a position or of the newest one, with none of the destination's own columns", async () => {
  await using scratch = await new TemporaryFiles().directory('elt-external-');
  const { destination, load } = notesImport(scratch.path);
  const first = await load();

  using database = open(destination.path, { readOnly: true });

  assert.deepEqual(
    {
      now: columns(database, 'SELECT * FROM loud_notes'),
      reading: readColumns(destination, first, [
        'loud_notes',
        'raw_loud_notes',
      ]),
      newest: readColumns(destination, newest(destination), [
        'loud_notes',
        'raw_loud_notes',
      ]),
      defined: definedColumns(destination, first, [
        'loud_notes',
        'raw_loud_notes',
      ]),
    },
    {
      now: computed,
      reading: [computed, computed],
      newest: [computed, computed],
      defined: [computed, computed],
    },
  );
});
