import assert from 'node:assert/strict';
import { hash } from 'node:crypto';
import {
  copyFile,
  mkdir,
  readFile,
  readdir,
  rm,
  writeFile,
} from 'node:fs/promises';
import { basename, join } from 'node:path';
import { setImmediate } from 'node:timers/promises';

import { Latch, SemaphoreSlim, untilAborted } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { Command } from '@zukhruf/process';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { Vector } from '@zukhruf/vectors';
import { fromSql } from '@zukhruf/vectors/sqlite';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  type DocumentFile,
  DocumentParser,
  DocumentText,
  EscalatedFailure,
  type FailureType,
  FileStorage,
  Gauge,
  IterableSource,
  type LoadedRow,
  LocalFiles,
  Pipeline,
  type PipelineClock,
  PipelineError,
  Rule,
  type RuleColumns,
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
import { jsonRows } from './testing/json-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// The version of an upstream, which the test moves to make a change.
class Version extends Gauge<number> {
  current = 0;

  protected async read(): Promise<number> {
    return this.current;
  }
}

// The change signal of both streams: a watch sees every stream change at its
// start, and again each time the test moves the version of its upstream.
const paced = (version: Version) => ({
  gauge: () => version,
  interval: 10,
  timeout: 10,
});

// Rows that name stored files by ref, loaded into raw_files and read through
// files; rows can change between runs, and every read of them fails while
// filesGone is set. Its notes come from a second store, which fails every
// read while notesGone is set, as an app's missing store does, and whose read
// waits for notesAfter to settle while it is set, as a slow store does.
class FilesHost {
  rows: readonly { readonly id: string; readonly ref: string }[] = [];
  filesGone = false;
  notesGone = false;
  notesAfter: (() => Promise<void>) | undefined;
  readonly version = new Version();
  readonly source = new IterableSource({
    identity: 'files',
    streams: {
      files: {
        description: 'The rows that the test sets.',
        jsonSchema: {
          type: 'object',
          description: 'A row naming a stored file.',
          properties: {
            id: { type: 'string', description: 'Row id.' },
            ref: { type: 'string', description: 'The stored file.' },
          },
          required: ['id', 'ref'],
        },
        primaryKey: ['id'],
        snapshot: () => {
          if (this.filesGone) throw new Error('the files store is gone');
          return this.rows;
        },
        changeSignal: paced(this.version),
      },
      notes: {
        description: 'No note.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => {
          if (this.notesGone) throw new Error('the notes store is gone');
          const after = this.notesAfter;
          return after === undefined
            ? []
            : (async function* () {
                await after();
                yield* [];
              })();
        },
        changeSignal: paced(this.version),
      },
    },
  });
}

// A parser of UTF-8 text files: a real DocumentParser, which records each
// file it parses, fails on the files named in failing, escalates the failure
// that escalating holds for a file, as MacOSDocumentParser escalates a
// deprecated pool's, and handles no file while handles is false.
class TextParser extends DocumentParser {
  readonly parsed: string[] = [];
  readonly failing = new Set<string>();
  readonly escalating = new Map<string, EscalatedFailure>();
  // Files whose read waits until their latch opens, or until the read stops,
  // as a parser that honors its signal does.
  readonly holding = new Map<string, Latch>();
  handles = true;

  async parse(path: string, signal?: AbortSignal): Promise<string | null> {
    this.parsed.push(basename(path));
    const held = this.holding.get(basename(path));
    if (held !== undefined) await untilAborted(held.wait(), signal);
    if (this.failing.has(basename(path)))
      throw new Error(`${basename(path)} is damaged`);
    const escalated = this.escalating.get(basename(path));
    if (escalated !== undefined) throw escalated;
    const text = await readFile(path, 'utf8');
    return text.trim() === '' ? null : text;
  }

  override async identityFor(_file: DocumentFile): Promise<string | null> {
    return this.handles ? this.identity : null;
  }
}

async function filesImport(
  directory: string,
  clock: PipelineClock = globalThis,
) {
  const store = join(directory, 'files');
  const { mkdir } = await import('node:fs/promises');
  await mkdir(store);
  const host = new FilesHost();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const target = destination.table('files');
  let parser = new TextParser('text-v1');
  const pipeline = new Pipeline({
    clock,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'files',
        source: host.source,
        destination,
        steps: [
          new Copy(host.source.streams.files, target),
          new Copy(host.source.streams.notes, destination.table('notes')),
        ],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'file_text',
        description: 'The text of each file a row names.',
        from: [target],
        compute: new DocumentText({
          parser: () => parser,
          files: new LocalFiles({ directory: store }),
          column: 'ref',
        }),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return {
    host,
    pipeline,
    parser: () => parser,
    replaceParser: (next: TextParser) => {
      parser = next;
    },
    file: (name: string, text: string) => writeFile(join(store, name), text),
    read: async (sql: string, signal: AbortSignal) =>
      (await shell(destination.path, sql, signal)).rows,
  };
}

// A reader such as the sqlite3 shell agents read with, in another process:
// read-only, and with an untrusted schema, as the shell keeps it. It reads
// through node:sqlite, as macOS /usr/bin/sqlite3 3.54.0 cannot open read-only
// a write-ahead log file whose -shm is gone (#8222). A read that fails, such
// as of a table no pass made yet, prints nothing and reads as no rows, as it
// did with the shell.
async function shell(database: string, sql: string, signal: AbortSignal) {
  const { stdout, stderr } = await new Command(
    process.execPath,
    [
      '--input-type=module',
      '-e',
      `import { DatabaseSync } from 'node:sqlite';
      const [, path, sql] = process.argv;
      const database = new DatabaseSync(path, { readOnly: true });
      database.exec('PRAGMA trusted_schema = OFF');
      process.stdout.write(JSON.stringify(database.prepare(sql).all()));`,
      database,
      sql,
    ],
    { env: process.env, clock: globalThis },
  ).run({ signal });
  return { rows: stdout === '' ? [] : jsonRows(stdout), stderr };
}

const text = 'SELECT ref, status, content, error FROM file_text ORDER BY ref';

test('a computed dataset stores the text of each file its input rows name, once for each file, and readers find it in the catalog', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  await files.file('photo.txt', ' ');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'a.txt' },
    { id: '3', ref: 'b.txt' },
    { id: '4', ref: 'photo.txt' },
  ];

  await files.pipeline.run();

  assert.deepEqual(await files.read(text, t.signal), [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
    { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
    { ref: 'photo.txt', status: 'empty', content: null, error: null },
  ]);
  assert.deepEqual(files.parser().parsed.toSorted(), [
    'a.txt',
    'b.txt',
    'photo.txt',
  ]);
  assert.deepEqual(
    (
      await files.read(
        "SELECT name FROM catalog WHERE name LIKE 'file_text%' ORDER BY name",
        t.signal,
      )
    ).map(({ name }) => name),
    [
      'file_text',
      'file_text.content',
      'file_text.error',
      'file_text.input_hash',
      'file_text.ref',
      'file_text.rule',
      'file_text.status',
    ],
  );
});

test('a computed dataset reads a view declared before it: the text of each file the view names, and none once the view stops naming it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const store = join(scratch.path, 'files');
  await mkdir(store);
  await writeFile(join(store, 'a.txt'), 'invoice 123');
  await writeFile(join(store, 'b.txt'), 'receipt');
  await writeFile(join(store, 'scan.pdf'), 'not text');
  const host = new FilesHost();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(scratch.path, 'data.sqlite'),
    }),
  );
  const target = destination.table('files');
  const named = new View({
    into: destination,
    name: 'text_files',
    description: 'The rows that name a text file.',
    columns: { id: 'Row id.', ref: 'The stored file.' },
    sql: "SELECT id, ref FROM files WHERE ref LIKE '%.txt'",
  });
  const parser = new TextParser('text-v1');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'files',
        source: host.source,
        destination,
        steps: [new Copy(host.source.streams.files, target)],
      }),
    ],
    derived: [
      named,
      new ComputedDataset({
        into: destination,
        name: 'file_text',
        description: 'The text of each file a text row names.',
        from: [named],
        compute: new DocumentText({
          parser: () => parser,
          files: new LocalFiles({ directory: store }),
          column: 'ref',
        }),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
    { id: '3', ref: 'scan.pdf' },
  ];

  await pipeline.run();
  const first = (await shell(destination.path, text, t.signal)).rows;
  host.rows = [{ id: '1', ref: 'a.txt' }];
  await pipeline.run();

  assert.deepEqual(first, [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
    { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
  ]);
  assert.deepEqual((await shell(destination.path, text, t.signal)).rows, [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
  ]);
  assert.deepEqual(parser.parsed.toSorted(), ['a.txt', 'b.txt']);
});

test('the next run reads only the files that are new or that another parser would read otherwise, and drops the text of a file no row names', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  await files.file('c.txt', 'contract');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  await files.pipeline.run();
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '3', ref: 'c.txt' },
  ];

  await files.pipeline.run();
  const second = files.parser().parsed.toSorted();
  files.replaceParser(new TextParser('text-v2'));
  await files.pipeline.run();

  assert.deepEqual(second, ['a.txt', 'b.txt', 'c.txt']);
  assert.deepEqual(files.parser().parsed.toSorted(), ['a.txt', 'c.txt']);
  assert.deepEqual(
    await files.read('SELECT ref, rule FROM file_text ORDER BY ref', t.signal),
    [
      { ref: 'a.txt', rule: 'text-v2' },
      { ref: 'c.txt', rule: 'text-v2' },
    ],
  );
});

test('a file that rows name and the files folder does not have fails its row with how to store it again, both on a read by a new parser and on a first read, and the run still succeeds', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  await files.pipeline.run();
  await rm(join(scratch.path, 'files', 'a.txt'));
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
    { id: '3', ref: 'c.txt' },
  ];
  files.replaceParser(new TextParser('text-v2'));

  await files.pipeline.run();

  const missing = (ref: string) =>
    `The files folder ${join(scratch.path, 'files')} has no file ${ref}. Reload the copy that stored it to store the file again.`;
  assert.deepEqual(
    await files.read(
      'SELECT ref, rule, status, content, error FROM file_text ORDER BY ref',
      t.signal,
    ),
    [
      {
        ref: 'a.txt',
        rule: 'text-v2',
        status: 'failed',
        content: null,
        error: missing('a.txt'),
      },
      {
        ref: 'b.txt',
        rule: 'text-v2',
        status: 'computed',
        content: 'receipt',
        error: null,
      },
      {
        ref: 'c.txt',
        rule: 'text-v2',
        status: 'failed',
        content: null,
        error: missing('c.txt'),
      },
    ],
  );
});

test('under a watch, a file that a commit removes with its rows while the file is read leaves no row once the refresh after that commit ends', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  const released = new Latch();
  files.parser().holding.set('b.txt', released);
  const controller = new AbortController();
  const watching = files.pipeline.watch({ signal: controller.signal });
  const status = `SELECT state, inputs, computed, failed, pending FROM derived_status WHERE dataset = 'file_text'`;

  try {
    await watching.next();
    await waitFor(
      () => {
        assert.ok(
          files.parser().parsed.includes('b.txt'),
          'b.txt was never read',
        );
      },
      { signal: t.signal, interval: 10 },
    );
    await rm(join(scratch.path, 'files', 'b.txt'));
    files.host.rows = [{ id: '1', ref: 'a.txt' }];
    files.host.version.current += 1;
    await watching.next();
    released.open();
    // The refresh that read b.txt counts two inputs; the one after the
    // commit that removed b.txt counts one.
    const after = await waitFor(
      async () => {
        const [row] = await files.read(status, t.signal);
        assert.deepEqual(row, {
          state: 'current',
          inputs: 1,
          computed: 1,
          failed: 0,
          pending: 0,
        });
        return row;
      },
      { signal: t.signal, interval: 10 },
    );

    assert.deepEqual(after, {
      state: 'current',
      inputs: 1,
      computed: 1,
      failed: 0,
      pending: 0,
    });
    assert.deepEqual(await files.read(text, t.signal), [
      { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
    ]);
  } finally {
    released.open();
    controller.abort();
    await watching.return(undefined);
  }
});

test('a file the parser fails on is stored failed with why, the run still succeeds, and the next run reads it again', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('bad.txt', 'contract');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'bad.txt' },
  ];
  files.parser().failing.add('bad.txt');

  await files.pipeline.run();
  const failed = await files.read(text, t.signal);
  files.parser().failing.clear();
  await files.pipeline.run();

  assert.deepEqual(failed, [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
    {
      ref: 'bad.txt',
      status: 'failed',
      content: null,
      error: 'bad.txt is damaged',
    },
  ]);
  assert.deepEqual(await files.read(text, t.signal), [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
    { ref: 'bad.txt', status: 'computed', content: 'contract', error: null },
  ]);
});

test('under a watch, a file whose parse escalates a failure ends the watch with that failure, before the file gets a row and before the dataset fails', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  files.parser().escalating.set('a.txt', escalated);
  const status = `SELECT state, error, pending FROM derived_status WHERE dataset = 'file_text'`;
  const controller = new AbortController();
  const kinds: string[] = [];
  const ended = (async () => {
    for await (const { kind } of files.pipeline.watch({
      signal: controller.signal,
    }))
      kinds.push(kind);
  })().then(
    () => 'the watch ended with no failure',
    (error: unknown) => error,
  );
  // A watch that holds the failure watches on: once the refresh stored what
  // it made of the file, the test stops it.
  const held = new AbortController();
  const holding = waitFor(
    async () => {
      const [row] = await files.read(status, t.signal);
      assert.notStrictEqual(row, undefined, 'refreshing');
      assert.notStrictEqual(row?.state, 'refreshing');
    },
    { signal: AbortSignal.any([t.signal, held.signal]), interval: 10 },
  ).then(() => controller.abort());

  let error;
  try {
    error = await ended;
  } finally {
    held.abort();
    controller.abort();
    await holding.catch((failure: unknown) => {
      if (failure !== held.signal.reason) throw failure;
    });
  }

  assert.equal(error, escalated);
  // The escalation ends the refresh as a stop does: it stays refreshing with
  // no error, its file still pending.
  assert.deepEqual(
    {
      kinds,
      parsed: files.parser().parsed,
      rows: await files.read(text, t.signal),
      status: await files.read(status, t.signal),
    },
    {
      kinds: ['pass'],
      parsed: ['a.txt'],
      rows: [],
      status: [{ state: 'refreshing', error: null, pending: 1 }],
    },
  );
});

test('a run whose parse of a file escalates a failure rejects with that failure, not a dataset failure, once its pass ended, and refreshes no more: the file is parsed once and gets no row, and the dataset does not fail', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  files.parser().escalating.set('a.txt', escalated);

  const error = await files.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.equal(error, escalated);
  // The escalation ends the refresh as a stop does: it stays refreshing with
  // no error, its file still pending.
  assert.deepEqual(
    {
      parsed: files.parser().parsed,
      rows: await files.read(text, t.signal),
      loaded: await files.read('SELECT id, ref FROM files', t.signal),
      status: await files.read(
        `SELECT state, error, pending FROM derived_status WHERE dataset = 'file_text'`,
        t.signal,
      ),
    },
    {
      parsed: ['a.txt'],
      rows: [],
      loaded: [{ id: '1', ref: 'a.txt' }],
      status: [{ state: 'refreshing', error: null, pending: 1 }],
    },
  );
});

test('a run whose parse escalates a failure in the refresh that a commit started starts no refresh for a later commit: the file is parsed once, the dataset stays refreshing, and the run rejects with that failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  const escalated = new EscalatedFailure(new Error('a newer host runs'));
  files.parser().escalating.set('a.txt', escalated);
  // The notes commit after the refresh that the files commit started parsed
  // the file and escalated. Under a run, no public fact marks the end of that
  // escalation: it writes no derived_status row, and the run's escalate only
  // keeps the failure, with no signal aborted. So this order rests on the
  // refresh's way from the parse's throw to its Escalated state, which takes
  // only the storage's disposal of the opened file and promise steps, and
  // ends before the notes copy stages and commits its read.
  files.host.notesAfter = () =>
    waitFor(() => assert.deepEqual(files.parser().parsed, ['a.txt']), {
      signal: t.signal,
      interval: 10,
    });

  const error = await files.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.equal(error, escalated);
  assert.deepEqual(
    {
      parsed: files.parser().parsed,
      notes: await files.read('SELECT count(*) AS n FROM notes', t.signal),
      status: await files.read(
        `SELECT state, error, pending FROM derived_status WHERE dataset = 'file_text'`,
        t.signal,
      ),
    },
    {
      parsed: ['a.txt'],
      notes: [{ n: 0 }],
      status: [{ state: 'refreshing', error: null, pending: 1 }],
    },
  );
});

test('under a watch, a file whose parse fails with an error that is not escalated is stored failed with why, and the watch goes on to its next pass', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('bad.txt', 'contract');
  files.host.rows = [{ id: '1', ref: 'bad.txt' }];
  files.parser().failing.add('bad.txt');
  const controller = new AbortController();
  const watching = files.pipeline.watch({ signal: controller.signal });

  let failed;
  let next;
  try {
    await watching.next();
    failed = await waitFor(
      async () => {
        const rows = await files.read(text, t.signal);
        assert.equal(rows.length, 1);
        return rows;
      },
      { signal: t.signal, interval: 10 },
    );
    files.host.version.current += 1;
    next = await watching.next();
  } finally {
    controller.abort();
    await watching.return(undefined);
  }

  assert.deepEqual(failed, [
    {
      ref: 'bad.txt',
      status: 'failed',
      content: null,
      error: 'bad.txt is damaged',
    },
  ]);
  assert.deepEqual(
    { done: next.done, kind: next.done ? undefined : next.value.kind },
    { done: false, kind: 'pass' },
  );
});

test('a format the parser stops handling keeps the text read before, and a file it never read is stored empty as unsupported', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  await files.pipeline.run();
  files.parser().handles = false;
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];

  await files.pipeline.run();

  assert.deepEqual(
    await files.read(
      'SELECT ref, status, rule, content FROM file_text ORDER BY ref',
      t.signal,
    ),
    [
      {
        ref: 'a.txt',
        status: 'computed',
        rule: 'text-v1',
        content: 'invoice 123',
      },
      { ref: 'b.txt', status: 'empty', rule: 'unsupported', content: null },
    ],
  );
  assert.deepEqual(files.parser().parsed, ['a.txt']);
});

// A parser that identifies each file by its name and its first bytes, as a
// parser of formats that name themselves does, and records what it saw.
class HeadParser extends TextParser {
  readonly identified: {
    readonly name: string;
    readonly heads: readonly string[];
  }[] = [];

  override async identityFor(file: DocumentFile): Promise<string | null> {
    const heads = [];
    for (const length of [3, 7])
      heads.push(new TextDecoder().decode(await file.head(length)));
    this.identified.push({ name: file.name, heads });
    return this.identity;
  }
}

test('a parser identifies a stored file by its file name, with its extension, and by the first bytes that it asks the storage for', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await mkdir(join(scratch.path, 'files', 'scans'));
  await files.file('scans/a.txt', 'invoice 123');
  await files.file('scans/b.md', 'note');
  files.host.rows = [
    { id: '1', ref: 'scans/a.txt' },
    { id: '2', ref: 'scans/b.md' },
  ];
  const parser = new HeadParser('text-v1');
  files.replaceParser(parser);

  await files.pipeline.run();

  assert.deepEqual(
    // Each refresh of the run asks again, with the same file.
    Object.fromEntries(
      parser.identified.map(({ name, heads }) => [name, heads]),
    ),
    { 'a.txt': ['inv', 'invoice'], 'b.md': ['not', 'note'] },
  );
  assert.deepEqual(await files.read(text, t.signal), [
    {
      ref: 'scans/a.txt',
      status: 'computed',
      content: 'invoice 123',
      error: null,
    },
    { ref: 'scans/b.md', status: 'computed', content: 'note', error: null },
  ]);
});

test('a parser that identifies a file by its first bytes fails only the row of a file that the storage does not hold, with how to store it again, and the run still succeeds', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  files.replaceParser(new HeadParser('text-v1'));
  await files.pipeline.run();
  await rm(join(scratch.path, 'files', 'a.txt'));
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
    { id: '3', ref: 'c.txt' },
  ];
  files.replaceParser(new HeadParser('text-v2'));

  await files.pipeline.run();

  const missing = (ref: string) =>
    `The files folder ${join(scratch.path, 'files')} has no file ${ref}. Reload the copy that stored it to store the file again.`;
  assert.deepEqual(await files.read(text, t.signal), [
    { ref: 'a.txt', status: 'failed', content: null, error: missing('a.txt') },
    { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
    { ref: 'c.txt', status: 'failed', content: null, error: missing('c.txt') },
  ]);
});

// A parser whose identity for a file names the format that the first bytes of
// the file tell, as MacOSDocumentParser's does, so it differs from the
// identity of the parser.
class FormatParser extends TextParser {
  override async identityFor(file: DocumentFile): Promise<string | null> {
    const format = new TextDecoder().decode(await file.head(3));
    return `${this.identity}:${format}`;
  }
}

test('a file that goes out of reach keeps its text while the parser is the same: a run after a change of another input reads only that input, and nothing is read again once the file is back', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  const parser = new FormatParser('text-v1');
  files.replaceParser(parser);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  await files.pipeline.run();
  await rm(join(scratch.path, 'files', 'a.txt'));
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];

  await files.pipeline.run();
  const away = {
    rows: await files.read(
      'SELECT ref, rule, status, content, error FROM file_text ORDER BY ref',
      t.signal,
    ),
    status: await files.read(
      "SELECT state, computed, failed, error FROM derived_status WHERE dataset = 'file_text'",
      t.signal,
    ),
    parsed: [...parser.parsed],
  };
  await files.file('a.txt', 'invoice 123');
  await files.file('c.txt', 'contract');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
    { id: '3', ref: 'c.txt' },
  ];
  await files.pipeline.run();

  assert.deepEqual(away, {
    rows: [
      {
        ref: 'a.txt',
        rule: 'text-v1:inv',
        status: 'computed',
        content: 'invoice 123',
        error: null,
      },
      {
        ref: 'b.txt',
        rule: 'text-v1:rec',
        status: 'computed',
        content: 'receipt',
        error: null,
      },
    ],
    status: [{ state: 'current', computed: 2, failed: 0, error: null }],
    parsed: ['a.txt', 'b.txt'],
  });
  assert.deepEqual(parser.parsed, ['a.txt', 'b.txt', 'c.txt']);
});

test('a file out of reach loses its text to a new parser: its row fails with how to store the file again', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  files.replaceParser(new FormatParser('text-v1'));
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  await files.pipeline.run();
  await rm(join(scratch.path, 'files', 'a.txt'));
  files.replaceParser(new FormatParser('text-v2'));

  await files.pipeline.run();

  assert.deepEqual(await files.read(text, t.signal), [
    {
      ref: 'a.txt',
      status: 'failed',
      content: null,
      error: `The files folder ${join(scratch.path, 'files')} has no file a.txt. Reload the copy that stored it to store the file again.`,
    },
  ]);
});

test('a file that a view names, out of reach, loses its text to a new parser: its row fails with how to store the file again', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const store = join(scratch.path, 'files');
  await mkdir(store);
  await writeFile(join(store, 'a.txt'), 'invoice 123');
  const host = new FilesHost();
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  const target = destination.table('files');
  const named = new View({
    into: destination,
    name: 'text_files',
    description: 'The rows that name a text file.',
    columns: { id: 'Row id.', ref: 'The stored file.' },
    sql: "SELECT id, ref FROM files WHERE ref LIKE '%.txt'",
  });
  let parser = new FormatParser('text-v1');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'files',
        source: host.source,
        destination,
        steps: [new Copy(host.source.streams.files, target)],
      }),
    ],
    derived: [
      named,
      new ComputedDataset({
        into: destination,
        name: 'file_text',
        description: 'The text of each file a text row names.',
        from: [named],
        compute: new DocumentText({
          parser: () => parser,
          files: new LocalFiles({ directory: store }),
          column: 'ref',
        }),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  host.rows = [{ id: '1', ref: 'a.txt' }];
  await pipeline.run();
  await rm(join(store, 'a.txt'));
  parser = new FormatParser('text-v2');

  await pipeline.run();

  assert.deepEqual((await shell(destination.path, text, t.signal)).rows, [
    {
      ref: 'a.txt',
      status: 'failed',
      content: null,
      error: `The files folder ${store} has no file a.txt. Reload the copy that stored it to store the file again.`,
    },
  ]);
});

test('a file out of reach that has no text to keep fails its row with how to store it again, also while the parser is the same: a file that was never stored, and one whose read failed before', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  const parser = new FormatParser('text-v1');
  parser.failing.add('bad.txt');
  files.replaceParser(parser);
  await files.file('bad.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'bad.txt' }];
  await files.pipeline.run();
  const before = await files.read(text, t.signal);
  await rm(join(scratch.path, 'files', 'bad.txt'));
  files.host.rows = [
    { id: '1', ref: 'bad.txt' },
    { id: '2', ref: 'never.txt' },
  ];

  await files.pipeline.run();

  const missing = (ref: string) =>
    `The files folder ${join(scratch.path, 'files')} has no file ${ref}. Reload the copy that stored it to store the file again.`;
  assert.deepEqual(before, [
    {
      ref: 'bad.txt',
      status: 'failed',
      content: null,
      error: 'bad.txt is damaged',
    },
  ]);
  assert.deepEqual(await files.read(text, t.signal), [
    {
      ref: 'bad.txt',
      status: 'failed',
      content: null,
      error: missing('bad.txt'),
    },
    {
      ref: 'never.txt',
      status: 'failed',
      content: null,
      error: missing('never.txt'),
    },
  ]);
});

test('a file with no text that goes out of reach stays empty while the parser is the same', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  files.replaceParser(new FormatParser('text-v1'));
  await files.file('photo.txt', '   ');
  files.host.rows = [{ id: '1', ref: 'photo.txt' }];
  await files.pipeline.run();
  await rm(join(scratch.path, 'files', 'photo.txt'));
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'photo.txt' },
    { id: '2', ref: 'b.txt' },
  ];

  await files.pipeline.run();

  assert.deepEqual(await files.read(text, t.signal), [
    { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
    { ref: 'photo.txt', status: 'empty', content: null, error: null },
  ]);
});

// A storage that keeps its files in a folder the rule may not read, as a
// database keeps them in its tables: open gives a temporary copy of the file
// that its dispose removes, as DatabaseFiles does, and head counts its reads.
// It stores nothing itself, because the rows of the test name files that it
// already holds.
class CopyingFiles extends FileStorage {
  override readonly identity = 'copying-files';
  override readonly reference = 'A file of the held folder.';
  heads = 0;
  // A ref whose open and head fail as a storage that cannot be reached fails,
  // each with its own message.
  unreachable: string | undefined;
  readonly #held: string;
  readonly #copies: string;

  constructor(held: string, copies: string) {
    super();
    this.#held = held;
    this.#copies = copies;
  }

  override async open(ref: string) {
    if (ref === this.unreachable)
      throw new Error('the held folder is unreachable');
    const path = join(this.#copies, `${crypto.randomUUID()}-${basename(ref)}`);
    await copyFile(join(this.#held, ref), path);
    return { path, [Symbol.asyncDispose]: () => rm(path) };
  }

  override async head(ref: string, length: number) {
    if (ref === this.unreachable)
      throw new Error('the held folder is unreachable for a read of a head');
    this.heads += 1;
    return (await readFile(join(this.#held, ref))).subarray(0, length);
  }

  override async save(): Promise<string> {
    throw new Error('unexpected save');
  }

  override async flush(): Promise<void> {
    throw new Error('unexpected flush');
  }

  override async retain(): Promise<void> {
    throw new Error('unexpected retain');
  }

  override failureType(): FailureType {
    throw new Error('unexpected failure');
  }

  override async [Symbol.asyncDispose](): Promise<void> {
    throw new Error('unexpected dispose');
  }
}

// The rows of Files, loaded into raw_files, and the text of each file that
// they name, which parser reads through a CopyingFiles over held.
async function copyingImport(directory: string, parser: TextParser) {
  const held = join(directory, 'held');
  const copies = join(directory, 'copies');
  await mkdir(held);
  await mkdir(copies);
  const storage = new CopyingFiles(held, copies);
  const host = new FilesHost();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const target = destination.table('files');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'files',
        source: host.source,
        destination,
        steps: [new Copy(host.source.streams.files, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'file_text',
        description: 'The text of each file a row names.',
        from: [target],
        compute: new DocumentText({
          parser: () => parser,
          files: storage,
          column: 'ref',
        }),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return {
    storage,
    host,
    pipeline,
    parser,
    copies,
    file: (name: string, content: string) =>
      writeFile(join(held, name), content),
    read: async (sql: string, signal: AbortSignal) =>
      (await shell(destination.path, sql, signal)).rows,
  };
}

test('the rule reads each file through its storage: the parser gets a path that the storage opened, the storage removes it after the parse, and a parser that identifies by name reads no bytes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await copyingImport(scratch.path, new TextParser('text-v1'));
  await files.file('a.txt', 'invoice 123');
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];

  await files.pipeline.run();

  assert.deepEqual(await files.read(text, t.signal), [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
    { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
  ]);
  assert.deepEqual(
    // Each copy is named by a UUID, a hyphen and the file name.
    files.parser.parsed.map((name) => name.slice(37)).toSorted(),
    ['a.txt', 'b.txt'],
  );
  assert.deepEqual(await readdir(files.copies), []);
  assert.equal(files.storage.heads, 0);
});

test('a storage that fails to open a file for a reason other than not holding it fails the refresh, as a failure of the storage and not of the row of the file', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await copyingImport(scratch.path, new TextParser('text-v1'));
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  files.storage.unreachable = 'a.txt';

  const error = await files.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof DerivedDatasetError, String(error));
  assert.deepEqual(
    { message: error.message, rows: await files.read(text, t.signal) },
    {
      message:
        'Derived dataset file_text failed: the held folder is unreachable',
      rows: [],
    },
  );
});

test('a storage that fails to read the first bytes of a file for a reason other than not holding it fails the refresh, when a parser identifies the file by those bytes', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await copyingImport(scratch.path, new HeadParser('text-v1'));
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  files.storage.unreachable = 'a.txt';

  const error = await files.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof DerivedDatasetError, String(error));
  assert.deepEqual(
    { message: error.message, rows: await files.read(text, t.signal) },
    {
      message:
        'Derived dataset file_text failed: the held folder is unreachable for a read of a head',
      rows: [],
    },
  );
});

test('a refresh that its watch stops while a file is parsed stores no row for that file and stays refreshing with no error, as a stop is not the file’s failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  const released = new Latch();
  files.parser().holding.set('a.txt', released);
  const status = `SELECT state, error, pending FROM derived_status WHERE dataset = 'file_text'`;
  const controller = new AbortController();
  const watching = files.pipeline.watch({ signal: controller.signal });

  let held;
  try {
    await watching.next();
    held = await waitFor(
      async () => {
        assert.deepEqual(files.parser().parsed, ['a.txt']);
        return await files.read(status, t.signal);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    controller.abort();
    await watching.return(undefined);
    released.open();
  }

  assert.deepEqual(
    {
      held,
      stopped: await files.read(
        `SELECT state, error FROM derived_status WHERE dataset = 'file_text'`,
        t.signal,
      ),
      rows: await files.read(text, t.signal),
    },
    {
      held: [{ state: 'refreshing', error: null, pending: 1 }],
      stopped: [{ state: 'refreshing', error: null }],
      rows: [],
    },
  );
});

test('a file that is slow to read holds only its own place: the text of the files read after it lands while it is still being read', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  const names = Array.from({ length: 40 }, (_, index) => `f${index}.txt`);
  for (const name of ['slow.txt', ...names])
    await files.file(name, `text of ${name}`);
  files.host.rows = ['slow.txt', ...names].map((ref, index) => ({
    id: String(index),
    ref,
  }));
  const released = new Latch();
  files.parser().holding.set('slow.txt', released);

  const running = files.pipeline.run();
  await waitFor(
    async () => {
      const landed = await files.read(
        "SELECT ref FROM file_text WHERE status = 'computed'",
        t.signal,
      );
      assert.ok(
        landed.length >= names.length,
        `only ${landed.length} of ${names.length} files landed while slow.txt was read`,
      );
    },
    { signal: t.signal, interval: 10 },
  );
  const whileHeld = await files.read(
    "SELECT ref FROM file_text WHERE ref = 'slow.txt'",
    t.signal,
  );
  released.open();
  await running;

  assert.deepEqual(whileHeld, []);
  assert.deepEqual(
    await files.read(
      "SELECT ref, status FROM file_text WHERE ref = 'slow.txt'",
      t.signal,
    ),
    [{ ref: 'slow.txt', status: 'computed' }],
  );
});

test('while a file is slow to read, derived_status says that the dataset refreshes and how many inputs are pending, and once the refresh ends that it is current, with each status counted', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  const names = Array.from({ length: 8 }, (_, index) => `f${index}.txt`);
  for (const name of ['slow.txt', ...names])
    await files.file(name, `text of ${name}`);
  files.host.rows = ['slow.txt', ...names].map((ref, index) => ({
    id: String(index),
    ref,
  }));
  const released = new Latch();
  files.parser().holding.set('slow.txt', released);
  const status = `SELECT kind, state, inputs, computed, failed, pending, as_of IS NOT NULL AS dated FROM derived_status WHERE dataset = 'file_text'`;

  const running = files.pipeline.run();
  const whileHeld = await waitFor(
    async () => {
      const [row] = await files.read(status, t.signal);
      assert.equal(row?.pending, 1);
      return row;
    },
    { signal: t.signal, interval: 10 },
  );
  released.open();
  await running;

  assert.deepEqual(
    { whileHeld, after: await files.read(status, t.signal) },
    {
      whileHeld: {
        kind: 'computed',
        state: 'refreshing',
        inputs: names.length + 1,
        computed: 0,
        failed: 0,
        pending: 1,
        dated: 0,
      },
      after: [
        {
          kind: 'computed',
          state: 'current',
          inputs: names.length + 1,
          computed: names.length + 1,
          failed: 0,
          pending: 0,
          dated: 1,
        },
      ],
    },
  );
});

test('a parser that fails on every file leaves the dataset current in derived_status, with each failure counted', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice');
  await files.file('b.txt', 'receipt');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  files.parser().failing.add('a.txt');
  files.parser().failing.add('b.txt');

  await files.pipeline.run();

  assert.deepEqual(
    await files.read(
      `SELECT state, error, inputs, computed, failed, pending FROM derived_status WHERE dataset = 'file_text'`,
      t.signal,
    ),
    [
      {
        state: 'current',
        error: null,
        inputs: 2,
        computed: 0,
        failed: 2,
        pending: 0,
      },
    ],
  );
});

test('a run whose other copy failed still stores the text of the files its loaded rows name, and then rejects with that copy’s failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  files.host.notesGone = true;

  const error = await files.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.errors.map(({ message }: Error) => message),
    ['the notes store is gone'],
  );
  assert.deepEqual(await files.read(text, t.signal), [
    { ref: 'a.txt', status: 'computed', content: 'invoice 123', error: null },
  ]);
});

test('under a watch, a file that is slow to read holds no pass back: the next pass loads while it is read, the file is read once, and the files that pass loaded get their text after it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const files = await filesImport(scratch.path);
  await files.file('slow.txt', 'contract');
  await files.file('b.txt', 'receipt');
  files.host.rows = [{ id: '1', ref: 'slow.txt' }];
  const released = new Latch();
  files.parser().holding.set('slow.txt', released);
  const controller = new AbortController();
  const watching = files.pipeline.watch({ signal: controller.signal });
  // A pass that waits on the held read never comes, and the test fails at its limit.
  const pass = () => untilAborted(watching.next(), t.signal);

  try {
    const first = await pass();
    await waitFor(
      () => {
        assert.ok(
          files.parser().parsed.includes('slow.txt'),
          'slow.txt was never read',
        );
      },
      { signal: t.signal, interval: 10 },
    );
    files.host.rows = [
      { id: '1', ref: 'slow.txt' },
      { id: '2', ref: 'b.txt' },
    ];
    files.host.version.current += 1;
    const second = await pass();
    const whileHeld = await files.read(text, t.signal);
    released.open();
    await waitFor(
      async () => {
        assert.notEqual(
          (
            await files.read(
              "SELECT ref FROM file_text WHERE ref = 'b.txt'",
              t.signal,
            )
          ).length,
          0,
          'b.txt never got its text',
        );
      },
      { signal: t.signal, interval: 10 },
    );

    assert.equal(first.done, false);
    assert.equal(second.done, false);
    assert.deepEqual(whileHeld, []);
    assert.deepEqual(files.parser().parsed.toSorted(), ['b.txt', 'slow.txt']);
    assert.deepEqual(await files.read(text, t.signal), [
      { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
      { ref: 'slow.txt', status: 'computed', content: 'contract', error: null },
    ]);
  } finally {
    released.open();
    controller.abort();
    await watching.return(undefined);
  }
});

test('derived_status gives as_of as the time the last refresh began to read, which refreshing_since shows while that refresh runs', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  // The timers of the process with a wall time that the test moves.
  let now = Date.UTC(2026, 0, 1);
  const files = await filesImport(scratch.path, {
    Date: { now: () => now },
    performance,
    setTimeout,
    clearTimeout,
  });
  await files.file('a.txt', 'invoice');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  files.parser().failing.add('a.txt');
  await files.pipeline.run();
  // The next run begins later, so its refresh's time is not the first one's.
  now += 20;
  // A failed file is read again only by the refresh after the passes, the
  // last refresh of the run; it waits on released, and the time moves
  // meanwhile, so the time it began and the time it ended differ.
  files.parser().failing.delete('a.txt');
  const released = new Latch();
  files.parser().holding.set('a.txt', released);
  const status = `SELECT state, as_of, refreshed_at, refreshing_since FROM derived_status WHERE dataset = 'file_text'`;

  const running = files.pipeline.run();
  const [whileHeld] = await waitFor(
    async () => {
      assert.equal(files.parser().parsed.length, 2);
      return await files.read(status, t.signal);
    },
    { signal: t.signal, interval: 10 },
  );
  now += 20;
  released.open();
  await running;
  const [after] = await files.read(status, t.signal);

  assert.equal(whileHeld?.state, 'refreshing');
  assert.equal(typeof whileHeld.refreshing_since, 'string');
  assert.deepEqual(
    {
      state: after?.state,
      as_of: after?.as_of,
      since: after?.refreshing_since,
    },
    { state: 'current', as_of: whileHeld.refreshing_since, since: null },
  );
  assert.equal(typeof after?.refreshed_at, 'string');
  assert.ok(
    String(after?.refreshed_at) > String(after?.as_of),
    `refreshed_at ${String(after?.refreshed_at)} is not after as_of ${String(after?.as_of)}`,
  );
});

// A stand-in for a model behind the Rule port, which a host calls for each
// file: each call answers in a later turn of the event loop, and a call that names a ref in
// holding waits until its refresh stops, then rejects with the stop, as an AI
// SDK call that honors its AbortSignal does.
// A real model needs the network and a key, and its answers vary, so a test
// cannot hold its calls or know what they return.
const answered = {
  answer: { type: 'text', description: 'What the model answered.' },
} as const;

class Model extends UniformRule<string, typeof answered, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The file.' };
  override readonly output = answered;
  override readonly batch = 1;
  override readonly concurrency: number;
  override readonly reads = ['ref'] as const;
  // The inputs of each call, in the order the calls began.
  readonly calls: string[][] = [];
  readonly holding = new Set<string>();

  constructor(concurrency: number) {
    super();
    this.concurrency = concurrency;
  }

  override read(row: LoadedRow<'ref'>) {
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async madeBy() {
    return 'model-1';
  }

  override async compute(inputs: readonly string[], signal?: AbortSignal) {
    this.calls.push([...inputs]);
    if (inputs.some((ref) => this.holding.has(ref)))
      await new Promise<never>((_, reject) =>
        signal?.addEventListener('abort', () => reject(signal.reason), {
          once: true,
        }),
      );
    await setImmediate();
    return inputs.map((ref) => ({ value: { answer: ref.toUpperCase() } }));
  }
}

// The rows of Files, loaded into raw_files and read through files, and the
// computed dataset answers, which model makes from each file a row names.
function modelImport(
  directory: string,
  model: Rule<string, RuleColumns, readonly string[]>,
) {
  const host = new FilesHost();
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const target = destination.table('files');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'files',
        source: host.source,
        destination,
        steps: [new Copy(host.source.streams.files, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'answers',
        description: 'What the model answered for each file a row names.',
        from: [target],
        compute: model,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return {
    host,
    pipeline,
    path: destination.path,
    read: async (sql: string, signal: AbortSignal) =>
      (await shell(destination.path, sql, signal)).rows,
  };
}

test('a rule call that fails stops the calls after it in its refresh: the call beside it lands its row, the refresh after the pass tries the failed file again beside the next one, the last file never reaches the model, and the run rejects with the failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  // The call of a.txt fails once the call beside it started, and the call
  // beside it answers once the refresh took that failure, which it does before
  // the event loop turns, unless its signal stopped it by then.
  class Refusing extends Model {
    #beside = new Latch();
    #refused = new Latch();
    override async compute(inputs: readonly string[], signal?: AbortSignal) {
      this.calls.push([...inputs]);
      if (inputs.includes('a.txt')) {
        this.#beside = new Latch();
        this.#refused = new Latch();
        await untilAborted(this.#beside.wait(), t.signal);
        this.#refused.open();
        throw new Error(`the model refused ${inputs.join(', ')}`);
      }
      this.#beside.open();
      await untilAborted(this.#refused.wait(), t.signal);
      await setImmediate();
      signal?.throwIfAborted();
      return inputs.map((ref) => ({ value: { answer: ref.toUpperCase() } }));
    }
  }
  const model = new Refusing(2);
  const answers = modelImport(scratch.path, model);
  answers.host.rows = ['a.txt', 'b.txt', 'c.txt', 'd.txt'].map(
    (ref, index) => ({ id: String(index), ref }),
  );

  const error = await answers.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof DerivedDatasetError, String(error));
  assert.deepEqual(
    {
      message: error.message,
      calls: model.calls,
      rows: await answers.read(
        'SELECT ref, status, answer FROM answers ORDER BY ref',
        t.signal,
      ),
    },
    {
      message: 'Derived dataset answers failed: the model refused a.txt',
      // The refresh for the commit, then the refresh after the pass.
      calls: [['a.txt'], ['b.txt'], ['a.txt'], ['c.txt']],
      rows: [
        { ref: 'b.txt', status: 'computed', answer: 'B.TXT' },
        { ref: 'c.txt', status: 'computed', answer: 'C.TXT' },
      ],
    },
  );
});

// Whichever of two calls beside each other fails first, the escalated failure
// is the refresh's (ADR 0037).
void test.each(
  [
    ['an ordinary failure first and an escalated failure after it', 'ordinary'],
    [
      'an escalated failure first and an ordinary failure after it',
      'escalated',
    ],
  ] as const,
  ([order, first]) =>
    test(`a refresh whose calls fail beside each other, ${order}, rejects with the escalated failure: the run rejects with it, not a dataset failure, and the dataset does not fail`, async (t) => {
      await using scratch = await new TemporaryFiles().directory(
        'elt-computed-',
      );
      const escalated = new EscalatedFailure(new Error('a newer host runs'));
      const ordinary = new Error('the model refused a.txt');
      const [failsFirst, failsAfter] =
        first === 'ordinary' ? [ordinary, escalated] : [escalated, ordinary];
      const settled = Promise.withResolvers<void>();
      // The call of a.txt fails at once; the call of b.txt fails once the
      // call of a.txt settled and the refresh took that failure, which it does
      // before the event loop turns.
      class Failing extends Model {
        override async compute(inputs: readonly string[]) {
          this.calls.push([...inputs]);
          if (inputs.includes('a.txt'))
            return Promise.reject(failsFirst).finally(() => settled.resolve());
          await settled.promise;
          await setImmediate();
          throw failsAfter;
        }
      }
      const model = new Failing(2);
      const answers = modelImport(scratch.path, model);
      answers.host.rows = ['a.txt', 'b.txt'].map((ref, index) => ({
        id: String(index),
        ref,
      }));

      const error = await answers.pipeline.run().then(
        () => assert.fail('the run reported no failure'),
        (error: unknown) => error,
      );

      assert.equal(error, escalated);
      assert.deepEqual(
        {
          calls: model.calls,
          status: await answers.read(
            `SELECT state, error FROM derived_status WHERE dataset = 'answers'`,
            t.signal,
          ),
        },
        {
          calls: [['a.txt'], ['b.txt']],
          status: [{ state: 'refreshing', error: null }],
        },
      );
    }),
);

test('a refresh that its watch stops while the model answers stays refreshing in derived_status, with no error, and the watch yields no dataset failure, as a stop is not the dataset’s failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const model = new Model(1);
  const answers = modelImport(scratch.path, model);
  answers.host.rows = [{ id: '0', ref: 'a.txt' }];
  model.holding.add('a.txt');
  const status = `SELECT state, error, pending FROM derived_status WHERE dataset = 'answers'`;
  const controller = new AbortController();
  const watching = answers.pipeline.watch({ signal: controller.signal });
  const kinds: string[] = [];

  let held;
  try {
    const first = await watching.next();
    if (!first.done) kinds.push(first.value.kind);
    held = await waitFor(
      async () => {
        assert.deepEqual(model.calls, [['a.txt']]);
        return await answers.read(status, t.signal);
      },
      { signal: t.signal, interval: 10 },
    );
  } finally {
    controller.abort();
    kinds.push(...(await Array.fromAsync(watching, ({ kind }) => kind)));
  }

  assert.deepEqual(
    { held, stopped: await answers.read(status, t.signal), kinds },
    {
      held: [{ state: 'refreshing', error: null, pending: 1 }],
      stopped: [{ state: 'refreshing', error: null, pending: 1 }],
      kinds: ['pass'],
    },
  );
});

test('a computed dataset whose rule cannot read an input row fails in derived_status with the error, and the run rejects with that dataset failure', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  // A rule with a bug in how it reads a loaded row.
  class Misread extends Model {
    override read(): never {
      throw new Error('the rule cannot read the row');
    }
  }
  const answers = modelImport(scratch.path, new Misread(1));
  answers.host.rows = [{ id: '0', ref: 'a.txt' }];

  const error = await answers.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof DerivedDatasetError, String(error));
  assert.deepEqual(
    {
      message: error.message,
      status: await answers.read(
        `SELECT state, error FROM derived_status WHERE dataset = 'answers'`,
        t.signal,
      ),
    },
    {
      message: 'Derived dataset answers failed: the rule cannot read the row',
      status: [{ state: 'failed', error: 'the rule cannot read the row' }],
    },
  );
});

test('a computed dataset whose input table a person dropped waits in derived_status, and keeps the rows it made', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const answers = modelImport(scratch.path, new Model(1));
  answers.host.rows = [{ id: '0', ref: 'a.txt' }];
  await answers.pipeline.run();
  // No operation of elt drops a loaded table: a person does it by hand, and
  // the copy cannot load it again while its store is gone.
  {
    using database = open(answers.path);
    database.exec('DROP TABLE raw_files');
  }
  answers.host.filesGone = true;

  await assert.rejects(answers.pipeline.run(), PipelineError);

  assert.deepEqual(
    {
      status: await answers.read(
        `SELECT state, error FROM derived_status WHERE dataset = 'answers'`,
        t.signal,
      ),
      rows: await answers.read(
        'SELECT ref, status, answer FROM answers',
        t.signal,
      ),
    },
    {
      status: [{ state: 'waiting', error: null }],
      rows: [{ ref: 'a.txt', status: 'computed', answer: 'A.TXT' }],
    },
  );
});

// A rule that only names its columns: the dataset checks them when it is
// constructed, before any input reaches compute.
class NamedColumns extends Rule<string, RuleColumns, readonly []> {
  override readonly key = { name: 'ref', description: 'The input.' };
  override readonly output: RuleColumns;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = [] as const;

  constructor(output: readonly string[]) {
    super();
    this.output = Object.fromEntries(
      output.map((name) => [name, { type: 'text', description: name }]),
    );
  }

  override read() {
    return null;
  }

  override async identity() {
    return null;
  }

  override async fingerprint() {
    return String(await this.identity());
  }

  override async compute() {
    return [];
  }
}

void test.each(
  [
    ['status', 'an engine column'],
    ['Committed_In', 'a column the dataset writes itself, in another case'],
    ['REPLACED_IN', 'the column its history adds, in another case'],
    ['_ELT_ROW_HASH', 'the hash of the values of a row, in another case'],
    ['ref', 'the key column'],
  ] as const,
  ([column, owner]) =>
    test(`a rule output column named ${column}, ${owner}, is refused when the dataset is constructed, by name`, () => {
      assert.throws(
        () =>
          new ComputedDataset({
            into: new SQLiteDestination({ path: ':memory:' }),
            name: 'file_text',
            description: 'The text of each file a row names.',
            from: [],
            compute: new NamedColumns(['content', column]),
          }),
        new TypeError(
          `Computed dataset file_text cannot have the column ${column}: the dataset already has the column ${column.toLowerCase()}`,
        ),
      );
    }),
);

test('a rule output column whose name holds a NUL is refused with a RangeError when the dataset is constructed, as SQLite would end its SQL at the NUL', () => {
  assert.throws(
    () =>
      new ComputedDataset({
        into: new SQLiteDestination({ path: ':memory:' }),
        name: 'file_text',
        description: 'The text of each file a row names.',
        from: [],
        compute: new NamedColumns(['content', 'page\0count']),
      }),
    RangeError,
  );
});

// A size and a vector of 3 dimensions for each file, as a model that measures
// files gives them; the test sets the answer for each ref.
const measured = {
  size: { type: 'integer', description: 'The size of the file.' },
  vector: {
    type: 'vector',
    dimensions: 3,
    description: 'The file as a vector.',
  },
} as const;

class Measure extends UniformRule<string, typeof measured, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The file.' };
  override readonly output = measured;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  readonly answers = new Map<string, RuleValues<typeof measured>>();

  override read(row: LoadedRow<'ref'>) {
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async madeBy() {
    return 'measure-1';
  }

  override async compute(
    refs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof measured>>[]> {
    return refs.map((ref) => ({ value: this.answers.get(ref) ?? {} }));
  }
}

function measuredRows(path: string) {
  using database = open(path, { readOnly: true });
  return database
    .prepare(
      'SELECT ref, status, error, size, typeof(size) AS stored, vector FROM answers ORDER BY ref',
    )
    .all()
    .map(({ ref, status, error, size, stored, vector }) => ({
      ref,
      status,
      error,
      size,
      stored,
      vector:
        vector instanceof Uint8Array
          ? [...fromSql(Vector, vector).values]
          : vector,
    }));
}

test('an integer column keeps each value as an INTEGER, and a vector column keeps the bytes that fromSql of @zukhruf/vectors/sqlite reads back', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const measure = new Measure();
  const answers = modelImport(scratch.path, measure);
  answers.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  measure.answers.set('a.txt', {
    size: Number.MAX_SAFE_INTEGER,
    vector: Vector.from([0.5, -1, 2]),
  });

  await answers.pipeline.run();

  assert.deepEqual(
    {
      rows: measuredRows(answers.path),
      declared: await answers.read(
        "SELECT name, type FROM pragma_table_info('raw_answers') WHERE name IN ('size', 'vector') ORDER BY name",
        t.signal,
      ),
    },
    {
      rows: [
        {
          ref: 'a.txt',
          status: 'computed',
          error: null,
          size: Number.MAX_SAFE_INTEGER,
          stored: 'integer',
          vector: [0.5, -1, 2],
        },
        {
          ref: 'b.txt',
          status: 'computed',
          error: null,
          size: null,
          stored: 'null',
          vector: null,
        },
      ],
      declared: [
        { name: 'size', type: 'INTEGER' },
        { name: 'vector', type: 'BLOB' },
      ],
    },
  );
});

test('a value that does not fit its column fails its row with why: an integer that is not safe names its column, a vector of other dimensions names both counts, and the other rows land', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const measure = new Measure();
  const answers = modelImport(scratch.path, measure);
  answers.host.rows = ['a.txt', 'b.txt', 'c.txt', 'd.txt'].map(
    (ref, index) => ({ id: String(index), ref }),
  );
  const fits = Vector.from([1, 2, 3]);
  measure.answers.set('a.txt', { size: 2 ** 53, vector: fits });
  measure.answers.set('b.txt', { size: 1.5, vector: fits });
  measure.answers.set('c.txt', { size: 7, vector: Vector.from([1, 2]) });
  measure.answers.set('d.txt', { size: 7, vector: fits });

  await answers.pipeline.run();

  assert.deepEqual(
    measuredRows(answers.path).map(({ ref, status, error, size }) => ({
      ref,
      status,
      error,
      size,
    })),
    [
      {
        ref: 'a.txt',
        status: 'failed',
        error:
          'The column size takes a safe integer, and the rule gave 9007199254740992.',
        size: null,
      },
      {
        ref: 'b.txt',
        status: 'failed',
        error: 'The column size takes a safe integer, and the rule gave 1.5.',
        size: null,
      },
      {
        ref: 'c.txt',
        status: 'failed',
        error:
          'The column vector takes a vector of 3 dimensions, and the rule gave one of 2.',
        size: null,
      },
      { ref: 'd.txt', status: 'computed', error: null, size: 7 },
    ],
  );
});

test('the value of each rule column has the type of its kind, so a rule cannot give a vector column a string or a text column a vector', () => {
  const values: RuleValues<{
    readonly text: { readonly type: 'text'; readonly description: string };
    readonly vector: typeof measured.vector;
  }>[] = [
    { text: 'a', vector: Vector.from([1, 2, 3]) },
    // @ts-expect-error -- a vector column takes a Vector
    { vector: 'a' },
    // @ts-expect-error -- a text column takes a string
    { text: Vector.from([1, 2, 3]) },
  ];

  assert.equal(values.length, 3);
});

// A stand-in for a model that a host pays for each text, keyed by the id of
// each row, whose text is its ref, so rows with one text share an output: it
// records the texts of each call, fails each text of failing on its own, as
// a model that refuses one input does, and finds nothing in each text of
// blank. model is its identity.
class Texts extends UniformRule<
  string,
  typeof answered,
  readonly ['id', 'ref']
> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = answered;
  override readonly batch = 8;
  override readonly concurrency = 1;
  override readonly reads = ['id', 'ref'] as const;
  readonly calls: string[][] = [];
  readonly failing = new Set<string>();
  // The texts in which the model finds nothing to keep.
  readonly blank = new Set<string>();
  model = 'model-1';

  override read(row: LoadedRow<'id' | 'ref'>) {
    return typeof row.id === 'string' && typeof row.ref === 'string'
      ? { key: row.id, input: row.ref }
      : null;
  }

  override async madeBy() {
    return this.model;
  }

  override async compute(
    texts: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof answered>>[]> {
    this.calls.push([...texts]);
    return texts.map((text) => {
      if (this.failing.has(text)) return { error: `the model refused ${text}` };
      if (this.blank.has(text)) return { empty: true };
      return { value: { answer: text.toUpperCase() } };
    });
  }
}

const answersById = 'SELECT id, status, answer FROM answers ORDER BY id';

test('a text that two keys share is one input of the rule, and each key gets its output', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const model = new Texts();
  const answers = modelImport(scratch.path, model);
  answers.host.rows = [
    { id: '1', ref: 'x' },
    { id: '2', ref: 'x' },
    { id: '3', ref: 'y' },
  ];

  await answers.pipeline.run();

  assert.deepEqual(
    { calls: model.calls, rows: await answers.read(answersById, t.signal) },
    {
      calls: [['x', 'y']],
      rows: [
        { id: '1', status: 'computed', answer: 'X' },
        { id: '2', status: 'computed', answer: 'X' },
        { id: '3', status: 'computed', answer: 'Y' },
      ],
    },
  );
});

test('a text that moves from a key that is gone to a new key, and a text that moves to a key whose own text changes, call no rule: each key takes the stored output, which reads computed in the dataset and in derived_status', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const model = new Texts();
  const answers = modelImport(scratch.path, model);
  answers.host.rows = [
    { id: '1', ref: 'x' },
    { id: '2', ref: 'y' },
  ];
  await answers.pipeline.run();
  // Key 1 is gone and its x moves to 2, whose own y moves to the new key 3,
  // as a passage added before them shifts the seq of each.
  answers.host.rows = [
    { id: '2', ref: 'x' },
    { id: '3', ref: 'y' },
  ];

  await answers.pipeline.run();

  assert.deepEqual(
    {
      calls: model.calls,
      rows: await answers.read(answersById, t.signal),
      status: await answers.read(
        `SELECT state, inputs, computed, failed, pending FROM derived_status WHERE dataset = 'answers'`,
        t.signal,
      ),
    },
    {
      calls: [['x', 'y']],
      rows: [
        { id: '2', status: 'computed', answer: 'X' },
        { id: '3', status: 'computed', answer: 'Y' },
      ],
      status: [
        { state: 'current', inputs: 2, computed: 2, failed: 0, pending: 0 },
      ],
    },
  );
});

test('a failed output is not reused: a text that failed under a key that is gone is given to the rule again for its new key', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const model = new Texts();
  const answers = modelImport(scratch.path, model);
  answers.host.rows = [{ id: '1', ref: 'x' }];
  model.failing.add('x');
  await answers.pipeline.run();
  const failed = await answers.read(answersById, t.signal);
  const before = model.calls.length;
  model.failing.clear();
  answers.host.rows = [{ id: '2', ref: 'x' }];

  await answers.pipeline.run();

  assert.deepEqual(
    {
      failed,
      calls: model.calls.slice(before),
      rows: await answers.read(answersById, t.signal),
    },
    {
      failed: [{ id: '1', status: 'failed', answer: null }],
      calls: [['x']],
      rows: [{ id: '2', status: 'computed', answer: 'X' }],
    },
  );
});

test('an empty output is reused: a text that the rule found nothing in, under a key that is gone, calls no rule for its new key, which reads empty', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const model = new Texts();
  const answers = modelImport(scratch.path, model);
  model.blank.add('x');
  answers.host.rows = [{ id: '1', ref: 'x' }];
  await answers.pipeline.run();
  answers.host.rows = [{ id: '2', ref: 'x' }];

  await answers.pipeline.run();

  assert.deepEqual(
    { calls: model.calls, rows: await answers.read(answersById, t.signal) },
    {
      calls: [['x']],
      rows: [{ id: '2', status: 'empty', answer: null }],
    },
  );
});

test('an output of another rule identity is not reused: a text that moves to a new key after the model changes is given to the rule again', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const model = new Texts();
  const answers = modelImport(scratch.path, model);
  answers.host.rows = [{ id: '1', ref: 'x' }];
  await answers.pipeline.run();
  model.model = 'model-2';
  answers.host.rows = [{ id: '2', ref: 'x' }];

  await answers.pipeline.run();

  assert.deepEqual(
    {
      calls: model.calls,
      rows: await answers.read(
        'SELECT id, rule, status, answer FROM answers ORDER BY id',
        t.signal,
      ),
    },
    {
      calls: [['x'], ['x']],
      rows: [{ id: '2', rule: 'model-2', status: 'computed', answer: 'X' }],
    },
  );
});

// A rule that fails every input while it handles them, and handles none once
// handles is false, as a parser that stops handling a format.
class Unhandled extends Rule<string, typeof answered, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The file.' };
  override readonly output = answered;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  handles = true;

  override read(row: LoadedRow<'ref'>) {
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async identity() {
    return this.handles ? 'unhandled-1' : null;
  }

  override async fingerprint() {
    return String(await this.identity());
  }

  override async compute(
    refs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof answered>>[]> {
    return refs.map((ref) => ({ error: `${ref} is refused` }));
  }
}

test('the rows of the inputs that the rule stops handling commit in one commit, each stored empty as unsupported with its input hash as the write of one row stored it', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const rule = new Unhandled();
  const answers = modelImport(scratch.path, rule);
  const refs = Array.from(
    { length: 30 },
    (_, index) => `r${String(index).padStart(2, '0')}`,
  );
  answers.host.rows = refs.map((ref) => ({ id: ref, ref }));
  await answers.pipeline.run();
  rule.handles = false;

  await answers.pipeline.run();

  const rows = await answers.read(
    'SELECT ref, input_hash, rule, status, error, answer, _elt_row_hash AS version, committed_in FROM raw_answers ORDER BY ref',
    t.signal,
  );
  assert.deepEqual(
    {
      commits: new Set(rows.map(({ committed_in }) => committed_in)).size,
      rows: rows.map(({ committed_in: _, version: __, ...row }) => row),
      // The row hash that the write of one unsupported row stored for r00.
      version: rows[0]?.version,
    },
    {
      commits: 1,
      rows: refs.map((ref) => ({
        ref,
        input_hash: hash('sha256', JSON.stringify(ref)),
        rule: 'unsupported',
        status: 'empty',
        error: null,
        answer: null,
      })),
      version:
        '3509587b4f151120f99f6d24391be86a6689b35c9301217a5ad11724b1fab846',
    },
  );
});

// A rule whose key is the id of a row and whose input is its ref, and which
// identifies no input while away is set.
class Shouted extends Rule<string, typeof answered, readonly ['id', 'ref']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = answered;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = ['id', 'ref'] as const;
  away = false;

  override read(row: LoadedRow<'id' | 'ref'>) {
    return typeof row.id === 'string' && typeof row.ref === 'string'
      ? { key: row.id, input: row.ref }
      : null;
  }

  override async identity(ref: string) {
    return this.away
      ? new UnidentifiedInput({ identity: 'shout' })
      : `shout:${ref}`;
  }

  override async fingerprint() {
    return 'shout';
  }

  override async compute(refs: readonly string[]) {
    return refs.map((ref) => ({ value: { answer: ref.toUpperCase() } }));
  }
}

test('while a rule identifies no input, a key whose input changed is computed under the identity that the rule gave for that case, and a key with the same input keeps its output', async (t) => {
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const rule = new Shouted();
  const answers = modelImport(scratch.path, rule);
  answers.host.rows = [
    { id: '1', ref: 'old' },
    { id: '2', ref: 'same' },
  ];
  await answers.pipeline.run();
  rule.away = true;
  answers.host.rows = [
    { id: '1', ref: 'new' },
    { id: '2', ref: 'same' },
  ];

  await answers.pipeline.run();

  assert.deepEqual(
    await answers.read(
      'SELECT id, rule, status, answer FROM answers ORDER BY id',
      t.signal,
    ),
    [
      { id: '1', rule: 'shout', status: 'computed', answer: 'NEW' },
      { id: '2', rule: 'shout:same', status: 'computed', answer: 'SAME' },
    ],
  );
});
