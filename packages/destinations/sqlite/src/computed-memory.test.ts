import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { Command } from '@zukhruf/process';
import { waitFor } from '@zukhruf/testing/async';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  type LoadedRow,
  Pipeline,
  Source,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
} from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// One run of ROWS notes of SIZE characters each into OUT, and a computed
// dataset of the length of each note, in batches of 10, in a process whose
// heap the test caps.
const lengths = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Connection, Copy, IterableSource, Pipeline, UniformRule } = await import('@eltjs/elt');
  const { ComputedDataset, SQLiteDestination, SQLiteSyncHistory, warehouse } = await import(process.env.DESTINATION);
  const { open } = await import('@zukhruf/sqlite-open');
  const rows = Number(process.env.ROWS);
  const size = Number(process.env.SIZE);
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'Long notes.',
        jsonSchema: { type: 'object', description: 'A note.', properties: { id: { type: 'string', description: 'Note id.' }, text: { type: 'string', description: 'Note text.' } }, required: ['id', 'text'] },
        primaryKey: ['id'],
        snapshot: function* () { for (let id = 0; id < rows; id++) yield { id: String(id), text: String(id).padEnd(size, 'x') }; },
      },
    },
  });
  class Length extends UniformRule {
    key = { name: 'id', description: 'Note id.' };
    output = { length: { type: 'integer', description: 'The length of the note.' } };
    batch = 10;
    concurrency = 2;
    reads = ['id', 'text'];
    read(row) { return { key: String(row.id), input: String(row.text) }; }
    async madeBy() { return 'length-v1'; }
    async compute(inputs) { return inputs.map((text) => ({ value: { length: text.length } })); }
  }
  const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  const target = destination.table('notes');
  const pipeline = new Pipeline({
    admission: new SemaphoreSlim(1),
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [new Connection({ name: 'notes', source, destination, steps: [new Copy(source.streams.notes, target)] })],
    derived: [new ComputedDataset({ into: destination, name: 'lengths', description: 'The length of each note.', from: [target], compute: new Length() })],
  });
  await pipeline.run();
`;

test('a computed refresh keeps the inputs it read on disk, so it computes inputs far larger than its heap', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-computed-memory-',
  );

  // 8,000 notes of 25,000 characters are 200 MB of text. A refresh that
  // holds every input it read runs out of the cap; one that keeps them on
  // disk holds the key and hash of each and the notes of the batches that
  // compute.
  const run = await new Command(
    process.execPath,
    ['--max-old-space-size=96', '--input-type=module', '-e', lengths],
    {
      // The package's own folder, where its dependencies resolve.
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
        OUT: directory.path,
        ROWS: '8000',
        SIZE: '25000',
      },
      clock: globalThis,
    },
  ).run({ signal: t.signal });

  // V8 names a heap limit it reached in the first lines it writes.
  assert.equal(
    run.exitCode,
    0,
    `${run.signal ?? ''}\n${run.stderr.slice(0, 1000)}`,
  );
  assert.deepEqual(
    storedRows(
      join(directory.path, 'data.sqlite'),
      'SELECT status, count(*) AS n, min(length) AS shortest FROM lengths GROUP BY status',
    ),
    [{ status: 'computed', n: 8000, shortest: 25_000 }],
  );
});

// One run of 50 notes into OUT, a view that gives each note a body of 200 KB,
// and a computed dataset of the size of each body.
const bodies = `
  const { SemaphoreSlim } = await import('@zukhruf/async');
  const { Connection, Copy, IterableSource, Pipeline, UniformRule } = await import('@eltjs/elt');
  const { ComputedDataset, SQLiteDestination, SQLiteSyncHistory, View, warehouse } = await import(process.env.DESTINATION);
  const { open } = await import('@zukhruf/sqlite-open');
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'Notes.',
        jsonSchema: { type: 'object', description: 'A note.', properties: { id: { type: 'string', description: 'Note id.' } }, required: ['id'] },
        primaryKey: ['id'],
        snapshot: function* () { for (let id = 0; id < 50; id++) yield { id: String(id) }; },
      },
    },
  });
  class Size extends UniformRule {
    key = { name: 'id', description: 'Note id.' };
    output = { size: { type: 'integer', description: 'The size of the body.' } };
    batch = 10;
    concurrency = 1;
    reads = ['id', 'body'];
    read(row) { return { key: String(row.id), input: row.body }; }
    async madeBy() { return 'size-v1'; }
    async compute(inputs) { return inputs.map((body) => ({ value: { size: body.length } })); }
  }
  const destination = new SQLiteDestination({ path: process.env.OUT + '/data.sqlite' });
  { using database = open(destination.path); warehouse.apply(database, { rows: 'keep' }); }
  const target = destination.table('notes');
  const view = new View({ into: destination, name: 'bodies', description: 'Each note with a body.', columns: { id: 'Note id.', body: 'A body of 200 KB.' }, sql: 'SELECT id, zeroblob(200000) AS body FROM notes' });
  const pipeline = new Pipeline({
    admission: new SemaphoreSlim(1),
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [new Connection({ name: 'notes', source, destination, steps: [new Copy(source.streams.notes, target)] })],
    derived: [view, new ComputedDataset({ into: destination, name: 'sizes', description: 'The size of each body.', from: [view], compute: new Size() })],
  });
  await pipeline.run();
`;

test('a refresh whose temp file cannot grow records the failed write of SQLite as its failure', async (t) => {
  await using directory = await new TemporaryFiles().directory(
    'elt-computed-memory-',
  );

  // The shell caps each file that the process writes at a few MB, which only
  // the temp file of the refresh outgrows, with its 10 MB of bodies.
  const run = await new Command(
    '/bin/sh',
    [
      '-c',
      'ulimit -f 4096 && exec "$@"',
      'sh',
      process.execPath,
      '--input-type=module',
      '-e',
      bodies,
    ],
    {
      cwd: join(import.meta.dirname, '..'),
      env: {
        ...process.env,
        DESTINATION: pathToFileURL(join(import.meta.dirname, 'index.ts')).href,
        OUT: directory.path,
      },
      clock: globalThis,
    },
  ).run({ signal: t.signal });

  // The run rejects with the failure of the dataset.
  assert.equal(run.exitCode, 1, run.stderr.slice(0, 1000));
  const statuses = storedRows(
    join(directory.path, 'data.sqlite'),
    `SELECT state, error FROM derived_status WHERE dataset = 'sizes'`,
  );
  assert.deepEqual(
    statuses.map(({ state }) => state),
    ['failed'],
  );
  // A write past the cap fails as an I/O error on Linux and as a full disk on
  // macOS.
  assert.match(
    String(statuses[0]?.error),
    /^(?:disk I\/O error|database or disk is full)$/,
  );
});

// The upstream of the test source, which the test fills before it reads.
class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// One note, n1: its first text and a checkpoint, then, once rest opens, its
// second text and a checkpoint, as a copy that commits a change while a
// refresh computes.
class Note extends Source {
  readonly identity = 'notes';
  readonly rest = new Latch();
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: {
        id: { type: 'string', description: 'Note id.' },
        text: { type: 'string', description: 'Note text.' },
      },
      required: ['id', 'text'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  protected readonly catalog = new Catalog([this.notes]);

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    const stream = configuration.stream.name;
    yield { stream, data: { id: 'n1', text: 'first' } };
    yield { type: 'STATE' as const, stream, state: { read: 1 } };
    await this.rest.wait();
    yield { stream, data: { id: 'n1', text: 'second' } };
    yield { type: 'STATE' as const, stream, state: { read: 2 } };
  }
}

const loud = {
  loud: { description: 'The text in capitals.', type: 'text' },
} as const;

// Each note's text in capitals; a call waits until computing opens, and each
// text it is called with is recorded.
class Shout extends UniformRule<string, typeof loud, readonly ['id', 'text']> {
  readonly computing = new Latch();
  readonly calls: string[] = [];
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output = loud;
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
    this.calls.push(...inputs);
    await this.computing.wait();
    return inputs.map((input) => ({ value: { loud: input.toUpperCase() } }));
  }
}

test('a refresh computes the input it read, also when a copy changes it while the rule computes, and the next refresh makes it again', async (t) => {
  await using scratch = await new TemporaryFiles().directory(
    'elt-computed-memory-',
  );
  const source = new Note();
  const shout = new Shout();
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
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
        steps: [
          new Copy(source.notes, target, {
            id: 'notes',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouts',
        description: 'Each note in capitals.',
        from: [target],
        compute: shout,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const run = pipeline.run();
  try {
    await waitFor(
      async () => {
        assert.deepEqual(shout.calls, ['first']);
      },
      { signal: t.signal, interval: 10 },
    );
    source.rest.open();
    await waitFor(
      async () => {
        assert.deepEqual(
          storedRows(destination.path, 'SELECT id, text FROM notes'),
          [{ id: 'n1', text: 'second' }],
        );
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    shout.computing.open();
    await run;
  }

  assert.deepEqual(shout.calls, ['first', 'second']);
  assert.deepEqual(
    storedRows(destination.path, 'SELECT id, status, loud FROM shouts'),
    [{ id: 'n1', status: 'computed', loud: 'SECOND' }],
  );
});
