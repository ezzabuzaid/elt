import assert from 'node:assert/strict';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  Pipeline,
  RowRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

type Note = {
  readonly id: number;
  readonly author: string;
  readonly text: string | null;
};

const measured = {
  words: { type: 'integer', description: 'The words of the note.' },
  loud: { type: 'text', description: 'The note in capitals.' },
} as const;

// The notes that the test sets, loaded into the file and measured by a
// RowRule. computed has the id of each note that the last run computed.
function notesImport(directory: string) {
  const host: { notes: readonly Note[]; computed: number[] } = {
    notes: [],
    computed: [],
  };
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes that the test sets.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: {
            id: { type: 'integer', description: 'Note id.' },
            author: { type: 'string', description: 'Who wrote the note.' },
            text: { type: ['string', 'null'], description: 'The note.' },
          },
          required: ['id', 'author'],
        },
        primaryKey: ['id'],
        snapshot: () => host.notes,
      },
    },
  });
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(directory, 'data.sqlite') }),
  );
  const table = destination.table('notes');
  const run = async ({
    madeBy = 'measure 1',
    columns = ['id'],
  }: {
    madeBy?: string;
    columns?: readonly ['id'] | readonly ['id', 'author', 'text'];
  } = {}) => {
    host.computed = [];
    await new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [new Copy(source.streams.notes, table)],
        }),
      ],
      derived: [
        new ComputedDataset({
          into: destination,
          name: 'measures',
          description: 'The measure of each note.',
          from: [table],
          compute: new RowRule({
            madeBy,
            key: { name: 'note', description: 'The note.', columns },
            reads: { id: 'integer', author: 'text', text: 'text' },
            output: measured,
            compute: ({ id, text }) => {
              host.computed.push(id);
              if (text === '') return { empty: true };
              if (text === '?') return { error: 'The note is no text.' };
              return {
                value: {
                  words: text.split(' ').length,
                  loud: text.toUpperCase(),
                },
              };
            },
          }),
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  };
  const read = (sql: string) => {
    using database = open(destination.path, { readOnly: true });
    return database
      .prepare(sql)
      .all()
      .map((row) => ({ ...row }));
  };
  return { host, run, read };
}

test('a RowRule makes one output row from each loaded row, keyed by the text of its key column, and an empty and an error result give the statuses empty and failed', async () => {
  await using directory = await new TemporaryFiles().directory('row-rule-');
  const { host, run, read } = notesImport(directory.path);
  host.notes = [
    { id: 1, author: 'a', text: 'buy milk' },
    { id: 2, author: 'a', text: '' },
    { id: 3, author: 'b', text: '?' },
  ];

  await run();

  assert.deepEqual(
    read('SELECT note, status, words, loud, error FROM measures ORDER BY note'),
    [
      {
        note: '1',
        status: 'computed',
        words: 2,
        loud: 'BUY MILK',
        error: null,
      },
      { note: '2', status: 'empty', words: null, loud: null, error: null },
      {
        note: '3',
        status: 'failed',
        words: null,
        loud: null,
        error: 'The note is no text.',
      },
    ],
  );
});

test('a changed row makes only its own output again', async () => {
  await using directory = await new TemporaryFiles().directory('row-rule-');
  const { host, run, read } = notesImport(directory.path);
  const unchanged = { id: 1, author: 'a', text: 'buy milk' };
  host.notes = [unchanged, { id: 2, author: 'a', text: 'call' }];
  await run();
  host.notes = [unchanged, { id: 2, author: 'a', text: 'call the bank' }];

  await run();

  assert.deepEqual(
    {
      computed: host.computed,
      rows: read('SELECT note, words FROM measures ORDER BY note'),
    },
    {
      computed: [2],
      rows: [
        { note: '1', words: 2 },
        { note: '2', words: 3 },
      ],
    },
  );
});

test('a changed madeBy makes every output again, and the same madeBy makes none', async () => {
  await using directory = await new TemporaryFiles().directory('row-rule-');
  const { host, run } = notesImport(directory.path);
  host.notes = [
    { id: 1, author: 'a', text: 'buy milk' },
    { id: 2, author: 'a', text: 'call' },
  ];
  await run();
  await run();
  const same = host.computed;

  await run({ madeBy: 'measure 2' });

  assert.deepEqual(
    { same, changed: host.computed.toSorted((a, b) => a - b) },
    { same: [], changed: [1, 2] },
  );
});

test('a NULL in a column that a RowRule reads fails the dataset with the name of the column and its kind', async () => {
  await using directory = await new TemporaryFiles().directory('row-rule-');
  const { host, run, read } = notesImport(directory.path);
  host.notes = [
    { id: 1, author: 'a', text: 'buy milk' },
    { id: 2, author: 'a', text: null },
  ];

  await assert.rejects(run(), DerivedDatasetError);

  assert.deepEqual(
    read("SELECT state, error FROM derived_status WHERE dataset = 'measures'"),
    [
      {
        state: 'failed',
        error: 'The rule reads the column text as text, and the row has NULL',
      },
    ],
  );
});

test('a key of several columns is the JSON array of their values, in the order that the key lists them', async () => {
  await using directory = await new TemporaryFiles().directory('row-rule-');
  const { host, run, read } = notesImport(directory.path);
  host.notes = [{ id: 7, author: 'a "b"', text: 'one\ntwo, three' }];

  await run({ columns: ['id', 'author', 'text'] });

  assert.deepEqual(read('SELECT note FROM measures'), [
    { note: JSON.stringify([7, 'a "b"', 'one\ntwo, three']) },
  ]);
});
