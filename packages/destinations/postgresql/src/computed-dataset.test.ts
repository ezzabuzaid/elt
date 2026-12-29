import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';

import { Latch, SemaphoreSlim, untilAborted } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import { Vector } from '@zukhruf/vectors';
import { fromSql } from 'pgvector';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  DocumentParser,
  DocumentText,
  IterableSource,
  type LoadedRow,
  LocalFiles,
  Pipeline,
  PipelineError,
  Rule,
  type RuleColumns,
  type RuleResult,
  type RuleValues,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  type PostgresIndex,
  PostgresSetupError,
  PostgresSyncHistory,
  type PostgresTable,
  View,
  hnsw,
  postgresSession,
  warehouse,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// Rows that name stored files by ref, loaded into _warehouse.raw_files and read
// through marts.files; rows can change between runs. Its notes fail every
// read while notesGone is set, as an app's missing store does.
class FilesHost {
  rows: readonly { readonly id: string; readonly ref: string }[] = [];
  notesGone = false;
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
        snapshot: () => this.rows,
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
          return [];
        },
      },
    },
  });
}

// A parser of UTF-8 text files: a real DocumentParser, which records each
// file it parses, fails on the files named in failing, and handles no file
// while handles is false.
class TextParser extends DocumentParser {
  readonly parsed: string[] = [];
  readonly failing = new Set<string>();
  // Files whose read waits until their latch opens.
  readonly holding = new Map<string, Latch>();
  handles = true;

  async parse(path: string): Promise<string | null> {
    this.parsed.push(basename(path));
    await this.holding.get(basename(path))?.wait();
    if (this.failing.has(basename(path)))
      throw new Error(`${basename(path)} is damaged`);
    const text = await readFile(path, 'utf8');
    return text.trim() === '' ? null : text;
  }

  override async identityFor(): Promise<string | null> {
    return this.handles ? this.identity : null;
  }
}

const text =
  'SELECT ref, status, content, error FROM marts.file_text ORDER BY ref';

async function filesImport(url: string, directory: string) {
  const store = join(directory, 'files');
  await mkdir(store);
  const host = new FilesHost();
  const destination = new PostgresDestination({ url });
  const target = destination.table('files');
  let parser = new TextParser('text-v1');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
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
    file: (name: string, content: string) =>
      writeFile(join(store, name), content),
  };
}

const client = (url: string, clients: AsyncDisposableStack) =>
  clients.adopt(postgres(url, { max: 1, onnotice: () => {} }), (sql) =>
    sql.end(),
  );

test('a computed dataset stores the text of each file its input rows name, once for each file, and readers find it in the catalog', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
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

  assert.deepEqual(
    {
      rows: [...(await sql.unsafe(text))],
      parsed: files.parser().parsed.toSorted(),
      catalog: (
        await sql<{ name: string }[]>`
          SELECT name FROM marts.catalog
          WHERE name LIKE '%file_text%' ORDER BY name`
      ).map(({ name }) => name),
    },
    {
      rows: [
        {
          ref: 'a.txt',
          status: 'computed',
          content: 'invoice 123',
          error: null,
        },
        { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
        { ref: 'photo.txt', status: 'empty', content: null, error: null },
      ],
      parsed: ['a.txt', 'b.txt', 'photo.txt'],
      catalog: [
        'file_text',
        'file_text.content',
        'file_text.error',
        'file_text.input_hash',
        'file_text.ref',
        'file_text.rule',
        'file_text.status',
      ],
    },
  );
});

test('a computed dataset reads a view declared before it: the text of each file the view names, and none once the view stops naming it', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const store = join(scratch.path, 'files');
  await mkdir(store);
  await writeFile(join(store, 'a.txt'), 'invoice 123');
  await writeFile(join(store, 'b.txt'), 'receipt');
  await writeFile(join(store, 'scan.pdf'), 'not text');
  const host = new FilesHost();
  const destination = new PostgresDestination({ url });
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
    history: new PostgresSyncHistory({ url }),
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
  const first = [...(await sql.unsafe(text))];
  host.rows = [{ id: '1', ref: 'a.txt' }];
  await pipeline.run();

  assert.deepEqual(
    {
      first,
      second: [...(await sql.unsafe(text))],
      parsed: parser.parsed.toSorted(),
    },
    {
      first: [
        {
          ref: 'a.txt',
          status: 'computed',
          content: 'invoice 123',
          error: null,
        },
        { ref: 'b.txt', status: 'computed', content: 'receipt', error: null },
      ],
      second: [
        {
          ref: 'a.txt',
          status: 'computed',
          content: 'invoice 123',
          error: null,
        },
      ],
      parsed: ['a.txt', 'b.txt'],
    },
  );
});

test('the next run reads only the files that are new or that another parser would read otherwise, and drops the text of a file no row names', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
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

  assert.deepEqual(
    {
      second,
      third: files.parser().parsed.toSorted(),
      rows: [
        ...(await sql`SELECT ref, rule FROM marts.file_text ORDER BY ref`),
      ],
    },
    {
      second: ['a.txt', 'b.txt', 'c.txt'],
      third: ['a.txt', 'c.txt'],
      rows: [
        { ref: 'a.txt', rule: 'text-v2' },
        { ref: 'c.txt', rule: 'text-v2' },
      ],
    },
  );
});

test('a file the parser fails on is stored failed with why, the run still succeeds, and the next run reads it again', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
  await files.file('a.txt', 'invoice 123');
  await files.file('bad.txt', 'contract');
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'bad.txt' },
  ];
  files.parser().failing.add('bad.txt');

  await files.pipeline.run();
  const failed = [...(await sql.unsafe(text))];
  files.parser().failing.clear();
  await files.pipeline.run();

  assert.deepEqual(
    { failed, retried: [...(await sql.unsafe(text))] },
    {
      failed: [
        {
          ref: 'a.txt',
          status: 'computed',
          content: 'invoice 123',
          error: null,
        },
        {
          ref: 'bad.txt',
          status: 'failed',
          content: null,
          error: 'bad.txt is damaged',
        },
      ],
      retried: [
        {
          ref: 'a.txt',
          status: 'computed',
          content: 'invoice 123',
          error: null,
        },
        {
          ref: 'bad.txt',
          status: 'computed',
          content: 'contract',
          error: null,
        },
      ],
    },
  );
});

test('a format the parser stops handling keeps the text read before, and a file it never read is stored empty as unsupported', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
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
    {
      rows: [
        ...(await sql`SELECT ref, status, rule, content FROM marts.file_text ORDER BY ref`),
      ],
      parsed: files.parser().parsed,
    },
    {
      rows: [
        {
          ref: 'a.txt',
          status: 'computed',
          rule: 'text-v1',
          content: 'invoice 123',
        },
        { ref: 'b.txt', status: 'empty', rule: 'unsupported', content: null },
      ],
      parsed: ['a.txt'],
    },
  );
});

test('a file that is slow to read holds only its own place: the text of the files read after it lands while it is still being read', async (t) => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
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
      const [row] = await sql<{ n: number }[]>`
        SELECT count(*)::int AS n FROM marts.file_text WHERE status = 'computed'`;
      const landed = row?.n ?? 0;
      assert.ok(
        landed >= names.length,
        `only ${landed} of ${names.length} files landed while slow.txt was read`,
      );
    },
    { signal: t.signal },
  );
  const whileHeld = [
    ...(await sql`SELECT ref FROM marts.file_text WHERE ref = 'slow.txt'`),
  ];
  released.open();
  await running;

  assert.deepEqual(
    {
      whileHeld,
      after: [
        ...(await sql`SELECT ref, status FROM marts.file_text WHERE ref = 'slow.txt'`),
      ],
    },
    { whileHeld: [], after: [{ ref: 'slow.txt', status: 'computed' }] },
  );
});

test('while a file is slow to read, marts.derived_status says that the dataset refreshes and how many inputs are pending, and once the refresh ends that it is current, with each status counted', async (t) => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
  const names = Array.from({ length: 8 }, (_, index) => `f${index}.txt`);
  for (const name of ['slow.txt', ...names])
    await files.file(name, `text of ${name}`);
  files.host.rows = ['slow.txt', ...names].map((ref, index) => ({
    id: String(index),
    ref,
  }));
  const released = new Latch();
  files.parser().holding.set('slow.txt', released);
  const status = () => sql`
    SELECT kind, state, inputs::int, computed::int, failed::int, pending::int,
      as_of IS NOT NULL AS dated
    FROM marts.derived_status WHERE dataset = 'marts.file_text'`;

  const running = files.pipeline.run();
  const whileHeld = await waitFor(
    async () => {
      const [row] = await status();
      assert.equal(row?.pending, 1);
      return { ...row };
    },
    { signal: t.signal },
  );
  released.open();
  await running;

  assert.deepEqual(
    { whileHeld, after: [...(await status())] },
    {
      whileHeld: {
        kind: 'computed',
        state: 'refreshing',
        inputs: names.length + 1,
        computed: 0,
        failed: 0,
        pending: 1,
        dated: false,
      },
      after: [
        {
          kind: 'computed',
          state: 'current',
          inputs: names.length + 1,
          computed: names.length + 1,
          failed: 0,
          pending: 0,
          dated: true,
        },
      ],
    },
  );
});

test('a parser that fails on every file leaves the dataset current in marts.derived_status, with each failure counted', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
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
    [
      ...(await sql`
        SELECT state, error, inputs::int, computed::int, failed::int, pending::int
        FROM marts.derived_status WHERE dataset = 'marts.file_text'`),
    ],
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

test('a refresh stopped while its statement waits for a lock on the dataset table settles while the lock is still held: the run ends as its passes did, the transaction of the refresh rolls back, its load closes, and marts.derived_status keeps what the refresh before it left', async (t) => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
  await files.file('a.txt', 'invoice');
  await files.file('b.txt', 'receipt');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  await files.pipeline.run();
  const status = async () => [
    ...(await sql`
      SELECT state, as_of, refreshed_at, refreshing_since, error, inputs::int,
        computed::int, failed::int, pending::int
      FROM marts.derived_status WHERE dataset = 'marts.file_text'`),
  ];
  const before = await status();
  files.host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  // Another session holds the dataset's table, so the refresh that the
  // commit of b asks for waits for it.
  const locker = await client(url, clients).reserve();
  clients.defer(() => locker.release());
  await locker`BEGIN`;
  await locker`LOCK TABLE _warehouse.raw_file_text IN ACCESS EXCLUSIVE MODE`;
  const controller = new AbortController();
  const running = files.pipeline.run({ signal: controller.signal });
  let settled: Awaited<typeof running> | undefined;
  try {
    await waitFor(
      async () => {
        const [row] = await sql<{ waiting: number }[]>`
          SELECT count(*)::int AS waiting FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = 'elt'
            AND wait_event_type = 'Lock'`;
        assert.equal(row?.waiting, 1);
      },
      { signal: t.signal },
    );

    controller.abort(new Error('the Mac is about to sleep'));
    // Only a stop of the refresh's statement settles the run before the
    // lock goes; else the test's limit ends the wait.
    settled = await untilAborted(running, t.signal);
  } finally {
    await locker`ROLLBACK`;
    await running;
  }

  assert.deepEqual(
    {
      rows: [...(await sql`SELECT ref FROM marts.file_text ORDER BY ref`)],
      run: settled.map(({ count }) => count),
      parsed: files.parser().parsed,
      status: await status(),
      open: [
        ...(await sql`
          SELECT count(*)::int AS n FROM _warehouse._elt_loads
          WHERE closed_at IS NULL`),
      ],
      transactions: [
        ...(await sql`
          SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = 'elt'
            AND state LIKE 'idle in transaction%'`),
      ],
    },
    {
      rows: [{ ref: 'a.txt' }],
      run: [2, 0],
      parsed: ['a.txt'],
      status: before,
      open: [{ n: 0 }],
      transactions: [{ n: 0 }],
    },
  );
});

test('a refresh stopped while it reads a slow view settles before the read ends: the run ends as its passes did, and the dataset stores none of what the view gives', async (t) => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const store = join(scratch.path, 'files');
  await mkdir(store);
  await writeFile(join(store, 'a.txt'), 'invoice');
  await writeFile(join(store, 'slow.txt'), 'receipt');
  const host = new FilesHost();
  const destination = new PostgresDestination({ url });
  const target = destination.table('files');
  // Its read waits a minute on the row of slow.txt, longer than the test's
  // limit and shorter than the statement limit.
  const slow = new View({
    into: destination,
    name: 'slow_files',
    description: 'The rows, read slowly at slow.txt.',
    columns: { id: 'Row id.', ref: 'The stored file.' },
    sql: "SELECT id, ref FROM files CROSS JOIN LATERAL (SELECT pg_sleep(CASE WHEN ref = 'slow.txt' THEN 60 ELSE 0 END)) AS waited",
  });
  const parser = new TextParser('text-v1');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'files',
        source: host.source,
        destination,
        steps: [new Copy(host.source.streams.files, target)],
      }),
    ],
    derived: [
      slow,
      new ComputedDataset({
        into: destination,
        name: 'file_text',
        description: 'The text of each file a slow row names.',
        from: [slow],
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
  host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'slow.txt' },
  ];
  const controller = new AbortController();
  const running = pipeline.run({ signal: controller.signal });
  let settled: Awaited<typeof running> | undefined;
  try {
    await waitFor(
      async () => {
        const [row] = await sql<{ sleeping: number }[]>`
          SELECT count(*)::int AS sleeping FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = 'elt'
            AND wait_event = 'PgSleep'`;
        assert.equal(row?.sleeping, 1);
      },
      { signal: t.signal },
    );

    controller.abort(new Error('the Mac is about to sleep'));
    // Only a stop of the read settles the run before the sleep ends; else
    // the test's limit ends the wait.
    settled = await untilAborted(running, t.signal);
  } finally {
    await running;
  }

  assert.deepEqual(
    {
      rows: [...(await sql`SELECT ref FROM marts.file_text ORDER BY ref`)],
      run: settled.map(({ count }) => count),
      parsed: parser.parsed,
    },
    { rows: [{ ref: 'a.txt' }], run: [2], parsed: ['a.txt'] },
  );
});

test('a run whose other copy failed still stores the text of the files its loaded rows name, and then rejects with that copy’s failure', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const files = await filesImport(url, scratch.path);
  await files.file('a.txt', 'invoice 123');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  files.host.notesGone = true;

  const error = await files.pipeline.run().then(
    () => assert.fail('the run reported no failure'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    {
      errors: error.errors.map(({ message }: Error) => message),
      rows: [...(await sql.unsafe(text))],
    },
    {
      errors: ['the notes store is gone'],
      rows: [
        {
          ref: 'a.txt',
          status: 'computed',
          content: 'invoice 123',
          error: null,
        },
      ],
    },
  );
});

test('the view of a computed dataset, read as of a position, shows the rows it had there after a later refresh changed one', async () => {
  await using database = await databases.database();
  await using scratch = await new TemporaryFiles().directory('elt-computed-');
  const url = database.connectionString;
  const files = await filesImport(url, scratch.path);
  const marts = new PostgresDestination({ url });
  await files.file('a.txt', 'first draft');
  files.host.rows = [{ id: '1', ref: 'a.txt' }];
  await files.pipeline.run();
  const positions = await marts.positions();
  if ('expired' in positions) assert.fail(positions.expired);
  const before = positions.at(-1);
  files.replaceParser(new TextParser('text-v2'));
  await files.file('a.txt', 'final');
  await files.pipeline.run();

  const then = await marts.reading(before);
  if ('expired' in then) assert.fail(then.expired);
  await using _then = then;
  const now = await marts.reading();
  if ('expired' in now) assert.fail(now.expired);
  await using _now = now;
  assert.deepEqual(
    {
      then: [...(await then.sql`SELECT ref, content FROM marts.file_text`)],
      now: [...(await now.sql`SELECT ref, content FROM marts.file_text`)],
    },
    {
      then: [{ ref: 'a.txt', content: 'first draft' }],
      now: [{ ref: 'a.txt', content: 'final' }],
    },
  );
});

// A size and a vector of dimensions for each file, as a model that measures
// files gives them; the test sets the answer for each ref.
const measured = (dimensions: number) =>
  ({
    size: { type: 'integer', description: 'The size of the file.' },
    vector: {
      type: 'vector',
      dimensions,
      description: 'The file as a vector.',
    },
  }) as const;

type Measured = ReturnType<typeof measured>;

// A rule that gives the answer set for each ref; each kind of measure
// names the columns it reads and the key and ref it reads of them.
abstract class Measuring<Reads extends readonly string[]> extends UniformRule<
  string,
  Measured,
  Reads
> {
  override readonly output: Measured;
  override readonly batch = 10;
  override readonly concurrency = 1;
  readonly answers = new Map<string, RuleValues<Measured>>();

  constructor(dimensions: number) {
    super();
    this.output = measured(dimensions);
  }

  override async madeBy() {
    return 'measure-1';
  }

  override async compute(
    refs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<Measured>>[]> {
    return refs.map((ref) => ({ value: this.answers.get(ref) ?? {} }));
  }
}

// A measure of each file, keyed by its ref.
class Measure extends Measuring<readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The file.' };
  override readonly reads = ['ref'] as const;

  override read(row: LoadedRow<'ref'>) {
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }
}

// The servers of the vector tests: the default image has no pgvector, and
// each database of this one starts with no extension vector.
const vectorServer = new Postgres({
  environment: process.env,
  image: 'pgvector/pgvector:pg18',
});
const vectorDatabases = warehouseDatabases(vectorServer);

// A pipeline that copies the rows of host into _warehouse.raw_files and
// measures each file into marts.measures.
function measuresPipeline(
  destination: PostgresDestination,
  url: string,
  host: FilesHost,
  measure: Measuring<readonly string[]>,
  indexes: readonly PostgresIndex[] = [],
) {
  const target = destination.table('files');
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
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
        name: 'measures',
        description: 'The size and vector of each file a row names.',
        from: [target],
        compute: measure,
        indexes,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// The type of each column of _warehouse.raw_measures that a rule adds.
const ruleColumnTypes = async (sql: postgres.Sql) => [
  ...(await sql`
    SELECT attname AS name, format_type(atttypid, atttypmod) AS type
    FROM pg_attribute
    WHERE attrelid = '_warehouse.raw_measures'::regclass
      AND attname IN ('size', 'vector')
    ORDER BY attname`),
];

// Each index of _warehouse.raw_measures but its primary key, as
// pg_get_indexdef gives it, with each derived name in place of its hash.
const indexesOfMeasures = async (sql: postgres.Sql) =>
  (
    await sql<{ definition: string }[]>`
      SELECT pg_get_indexdef(i.indexrelid) AS definition
      FROM pg_index i
      WHERE i.indrelid = '_warehouse.raw_measures'::regclass
        AND NOT i.indisprimary`
  )
    .map(({ definition }) =>
      definition.replace(/ix_elt_[0-9a-f]{16}/, 'ix_elt_<hash>'),
    )
    .sort();

const hasVectorExtension = async (sql: postgres.Sql) =>
  (await sql`SELECT 1 FROM pg_extension WHERE extname = 'vector'`).length === 1;

test('a vector column of a rule is a vector(n) of pgvector that keeps each float32 value, and the destination creates the extension vector in a database that has none', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const measure = new Measure(3);
  host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'b.txt' },
  ];
  measure.answers.set('a.txt', {
    size: Number.MAX_SAFE_INTEGER,
    vector: Vector.from([1 / 3, -1, 2]),
  });
  const before = await hasVectorExtension(sql);

  await measuresPipeline(
    new PostgresDestination({ url }),
    url,
    host,
    measure,
  ).run();

  assert.deepEqual(
    {
      before,
      after: await hasVectorExtension(sql),
      rows: (
        await sql<
          {
            ref: string;
            status: string;
            size: string | null;
            vector: string | null;
          }[]
        >`SELECT ref, status, size, vector::text AS vector FROM marts.measures ORDER BY ref`
      ).map(({ vector, ...row }) => {
        const values = fromSql(vector);
        assert.ok(values === null || Array.isArray(values), vector ?? '');
        return {
          ...row,
          vector: values === null ? null : [...Vector.from(values).values],
        };
      }),
      declared: await ruleColumnTypes(sql),
    },
    {
      before: false,
      after: true,
      rows: [
        {
          ref: 'a.txt',
          status: 'computed',
          size: String(Number.MAX_SAFE_INTEGER),
          vector: [Math.fround(1 / 3), -1, 2],
        },
        { ref: 'b.txt', status: 'computed', size: null, vector: null },
      ],
      declared: [
        { name: 'size', type: 'bigint' },
        { name: 'vector', type: 'vector(3)' },
      ],
    },
  );
});

test('a declared HNSW index and a btree index are made at a refresh, and a changed declaration drops the index it no longer has and makes the new one in place, while an index of a person stays and each row keeps its commit', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const measure = new Measure(3);
  const destination = new PostgresDestination({ url });
  host.rows = [{ id: '1', ref: 'a.txt' }];
  measure.answers.set('a.txt', { size: 1, vector: Vector.from([1, 0, 0]) });
  await measuresPipeline(destination, url, host, measure, [
    { type: 'btree', columns: ['committed_in'] },
    {
      type: 'vector',
      column: 'vector',
      metric: 'cosine',
      build: hnsw({ m: 8, efConstruction: 32 }),
    },
  ]).run();
  const declared = await indexesOfMeasures(sql);
  await sql`CREATE INDEX own_size ON _warehouse.raw_measures (size)`;
  const commits = async () => [
    ...(await sql`SELECT ref, committed_in FROM _warehouse.raw_measures`),
  ];
  const committed = await commits();

  await measuresPipeline(destination, url, host, measure, [
    { type: 'vector', column: 'vector', metric: 'euclidean', build: hnsw() },
  ]).run();

  assert.deepEqual(
    {
      declared,
      changed: await indexesOfMeasures(sql),
      committed: await commits(),
    },
    {
      declared: [
        'CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING btree (committed_in)',
        "CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_cosine_ops) WITH (m='8', ef_construction='32')",
      ],
      changed: [
        'CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_l2_ops)',
        'CREATE INDEX own_size ON _warehouse.raw_measures USING btree (size)',
      ],
      committed,
    },
  );
});

test('a change of only the metric, only m or only efConstruction of a declared HNSW vector index makes the index again with the new declaration', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const measure = new Measure(3);
  const destination = new PostgresDestination({ url });
  host.rows = [{ id: '1', ref: 'a.txt' }];
  measure.answers.set('a.txt', { vector: Vector.from([1, 0, 0]) });
  const declarations = [
    { metric: 'cosine', m: 8, efConstruction: 32 },
    { metric: 'euclidean', m: 8, efConstruction: 32 },
    { metric: 'euclidean', m: 16, efConstruction: 32 },
    { metric: 'euclidean', m: 16, efConstruction: 64 },
  ] as const;
  const made: string[][] = [];

  for (const { metric, m, efConstruction } of declarations) {
    await measuresPipeline(destination, url, host, measure, [
      {
        type: 'vector',
        column: 'vector',
        metric,
        build: hnsw({ m, efConstruction }),
      },
    ]).run();
    made.push(await indexesOfMeasures(sql));
  }

  assert.deepEqual(made, [
    [
      "CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_cosine_ops) WITH (m='8', ef_construction='32')",
    ],
    [
      "CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_l2_ops) WITH (m='8', ef_construction='32')",
    ],
    [
      "CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_l2_ops) WITH (m='16', ef_construction='32')",
    ],
    [
      "CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_l2_ops) WITH (m='16', ef_construction='64')",
    ],
  ]);
});

test('a vector column that Postgres refuses for another reason than a missing type, such as more dimensions than pgvector allows, fails the dataset with the error of Postgres, of failure type system, and not with a PostgresSetupError', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // A person made the extension, as a destination with createExtension:
  // false asks.
  await sql`CREATE EXTENSION vector`;
  const host = new FilesHost();
  const destination = new PostgresDestination({ url, createExtension: false });
  host.rows = [{ id: '1', ref: 'a.txt' }];

  const failed = await measuresPipeline(
    destination,
    url,
    host,
    new Measure(16_001),
  )
    .run()
    .then(
      () => assert.fail('the dataset reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(failed instanceof DerivedDatasetError, String(failed));
  assert.ok(
    failed.cause instanceof postgres.PostgresError,
    String(failed.cause),
  );
  assert.deepEqual(
    {
      code: failed.cause.code,
      failureType: destination.failureType(failed.cause),
    },
    { code: '22023', failureType: 'system' },
  );
});

test('a change of the dimensions of a vector column makes the table again with the new vector(n), and the refresh makes its declared HNSW index on the new table', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const destination = new PostgresDestination({ url });
  const indexes = [
    { type: 'vector', column: 'vector', metric: 'cosine', build: hnsw() },
  ] as const;
  host.rows = [{ id: '1', ref: 'a.txt' }];
  const three = new Measure(3);
  three.answers.set('a.txt', { vector: Vector.from([1, 0, 0]) });
  await measuresPipeline(destination, url, host, three, indexes).run();
  // The table is made again, not altered: pgvector does not cast the vector
  // of a row to other dimensions, and the index must come back on the new
  // table.
  const before =
    await sql`SELECT '_warehouse.raw_measures'::regclass::oid AS oid`;
  const four = new Measure(4);
  four.answers.set('a.txt', { vector: Vector.from([0, 1, 0, 0]) });

  await measuresPipeline(destination, url, host, four, indexes).run();

  assert.deepEqual(
    {
      remade:
        (await sql`SELECT '_warehouse.raw_measures'::regclass::oid AS oid`)[0]
          ?.oid !== before[0]?.oid,
      declared: await ruleColumnTypes(sql),
      indexes: await indexesOfMeasures(sql),
      rows: [
        ...(await sql`SELECT ref, vector::text AS vector FROM marts.measures`),
      ],
    },
    {
      remade: true,
      declared: [
        { name: 'size', type: 'bigint' },
        { name: 'vector', type: 'vector(4)' },
      ],
      indexes: [
        'CREATE INDEX ix_elt_<hash> ON _warehouse.raw_measures USING hnsw (vector vector_cosine_ops)',
      ],
      rows: [{ ref: 'a.txt', vector: '[0,1,0,0]' }],
    },
  );
});

test('a destination that may not create the extension fails a dataset with a vector column in a database with no type vector, with a PostgresSetupError of failure type config, and creates nothing', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const measure = new Measure(3);
  const destination = new PostgresDestination({ url, createExtension: false });
  host.rows = [{ id: '1', ref: 'a.txt' }];

  const failed = await measuresPipeline(destination, url, host, measure)
    .run()
    .then(
      () => assert.fail('the dataset reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(failed instanceof DerivedDatasetError, String(failed));
  assert.ok(failed.cause instanceof PostgresSetupError, String(failed.cause));
  assert.deepEqual(
    {
      message: failed.cause.message,
      failureType: destination.failureType(failed.cause),
      extension: await hasVectorExtension(sql),
      table: (
        await sql<
          { missing: boolean }[]
        >`SELECT to_regclass('_warehouse.raw_measures') IS NULL AS missing`
      )[0]?.missing,
    },
    {
      message:
        'Computed dataset measures has a vector column, and the database has no type vector: run CREATE EXTENSION vector in it, or let the PostgresDestination create it (createExtension: true)',
      failureType: 'config',
      extension: false,
      table: true,
    },
  );
});

test('a server with no pgvector installed fails a dataset with a vector column with a PostgresSetupError of failure type config, and creates nothing', async () => {
  // The default image of the fixture has no pgvector: CREATE EXTENSION
  // vector fails there with SQLSTATE 0A000.
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const destination = new PostgresDestination({ url });
  host.rows = [{ id: '1', ref: 'a.txt' }];

  const failed = await measuresPipeline(destination, url, host, new Measure(3))
    .run()
    .then(
      () => assert.fail('the dataset reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(failed instanceof DerivedDatasetError, String(failed));
  assert.ok(failed.cause instanceof PostgresSetupError, String(failed.cause));
  assert.deepEqual(
    {
      message: failed.cause.message,
      failureType: destination.failureType(failed.cause),
      table: (
        await sql<
          { missing: boolean }[]
        >`SELECT to_regclass('_warehouse.raw_measures') IS NULL AS missing`
      )[0]?.missing,
    },
    {
      message:
        'Computed dataset measures has a vector column, and the server has no pgvector to create the extension vector from: install pgvector on the server',
      failureType: 'config',
      table: true,
    },
  );
});

test('a role that may not create the extension vector fails a dataset with a vector column with the SQLSTATE 42501 of Postgres, of failure type config', async () => {
  await using database = await vectorServer.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // pgvector 0.8.7 is not a trusted extension: only a superuser creates it,
  // also in a database that the role owns. Roles belong to the whole server,
  // which other tests share.
  const role = `owner_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  const name = new URL(url).pathname.slice(1);
  await sql.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
  clients.defer(async () => {
    await sql.unsafe(
      `REASSIGN OWNED BY ${role} TO CURRENT_USER; DROP OWNED BY ${role}; DROP ROLE ${role}`,
    );
  });
  await sql.unsafe(`ALTER DATABASE "${name}" OWNER TO ${role}`);
  const owner = new URL(url);
  owner.username = role;
  owner.password = password;
  // The host applies the warehouse with the role that owns the database.
  await warehouse.apply(postgresSession(client(owner.href, clients)), {
    rows: 'replace',
  });
  const destination = new PostgresDestination({ url: owner.href });
  const host = new FilesHost();
  host.rows = [{ id: '1', ref: 'a.txt' }];

  const failed = await measuresPipeline(
    destination,
    owner.href,
    host,
    new Measure(3),
  )
    .run()
    .then(
      () => assert.fail('the dataset reported no failure'),
      (error: unknown) => error,
    );

  assert.ok(failed instanceof DerivedDatasetError, String(failed));
  assert.ok(
    failed.cause instanceof postgres.PostgresError,
    String(failed.cause),
  );
  assert.deepEqual(
    {
      code: failed.cause.code,
      failureType: destination.failureType(failed.cause),
      extension: await hasVectorExtension(sql),
    },
    { code: '42501', failureType: 'config', extension: false },
  );
});

void test.each(
  [
    [
      { type: 'vector', column: 'size', metric: 'cosine', build: hnsw() },
      'Computed dataset measures declares a vector index on size, which is bigint, not a vector',
    ],
    [
      { type: 'btree', columns: ['size', 'missing'] },
      'Computed dataset measures declares an index on missing, which "_warehouse"."raw_measures" does not have',
    ],
  ] as const,
  ([index, error]) =>
    test(`an index ${JSON.stringify(index)} is refused when the dataset is constructed`, () => {
      assert.throws(
        () =>
          new ComputedDataset({
            into: new PostgresDestination({ url: 'postgres://localhost/none' }),
            name: 'measures',
            description: 'The size and vector of each file a row names.',
            from: [],
            compute: new Measure(3),
            indexes: [index],
          }),
        new TypeError(error),
      );
    }),
);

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
    ['replaced_in', 'the column its history adds'],
    ['committed_in', 'a column the dataset writes itself'],
    ['status', 'an engine column'],
    ['ref', 'the key column'],
  ] as const,
  ([column, owner]) =>
    test(`a rule output column named ${column}, ${owner}, is refused when the dataset is constructed`, () => {
      assert.throws(
        () =>
          new ComputedDataset({
            into: new PostgresDestination({ url: 'postgres://localhost/none' }),
            name: 'file_text',
            description: 'The text of each file a row names.',
            from: [],
            compute: new NamedColumns(['content', column]),
          }),
        new TypeError(
          `Computed dataset file_text cannot have the column ${column}: the dataset already has the column ${column}`,
        ),
      );
    }),
);

test('a rule output column that differs from the column of the history only in case is its own column, as Postgres keeps the case of a quoted name', () => {
  const dataset = new ComputedDataset({
    into: new PostgresDestination({ url: 'postgres://localhost/none' }),
    name: 'file_text',
    description: 'The text of each file a row names.',
    from: [],
    compute: new NamedColumns(['REPLACED_IN', 'Committed_In']),
  });

  assert.equal(dataset.name, 'file_text');
});

// Measure keyed by the id of each row, whose input is the ref, so rows that
// name one file share its size and vector; it records the refs of each call.
class MeasureById extends Measuring<readonly ['id', 'ref']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly reads = ['id', 'ref'] as const;
  readonly calls: string[][] = [];

  override read(row: LoadedRow<'id' | 'ref'>) {
    return typeof row.id === 'string' && typeof row.ref === 'string'
      ? { key: row.id, input: row.ref }
      : null;
  }

  override async compute(refs: readonly string[]) {
    this.calls.push([...refs]);
    return super.compute(refs);
  }
}

test('a file that two rows name is measured once, and a file whose row moves to a new id or to an id whose own file changes is not measured again: each id takes the stored size and vector, each value exact, as computed', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const measure = new MeasureById(3);
  measure.answers.set('a.txt', {
    size: Number.MAX_SAFE_INTEGER,
    vector: Vector.from([1 / 3, -1, 2]),
  });
  measure.answers.set('b.txt', {
    size: 7,
    vector: Vector.from([0.1, 0.2, 0.3]),
  });
  const pipeline = measuresPipeline(
    new PostgresDestination({ url }),
    url,
    host,
    measure,
  );
  host.rows = [
    { id: '1', ref: 'a.txt' },
    { id: '2', ref: 'a.txt' },
    { id: '3', ref: 'b.txt' },
  ];
  await pipeline.run();
  // Ids 1 and 2 are gone and their a.txt moves to 3, whose own b.txt moves
  // to the new id 4.
  host.rows = [
    { id: '3', ref: 'a.txt' },
    { id: '4', ref: 'b.txt' },
  ];

  await pipeline.run();

  assert.deepEqual(
    {
      calls: measure.calls,
      rows: (
        await sql<
          { id: string; status: string; size: string; vector: string }[]
        >`SELECT id, status, size, vector::text AS vector FROM marts.measures ORDER BY id`
      ).map(({ vector, ...row }) => {
        const values = fromSql(vector);
        assert.ok(Array.isArray(values), vector);
        return { ...row, vector: [...Vector.from(values).values] };
      }),
    },
    {
      calls: [['a.txt', 'b.txt']],
      rows: [
        {
          id: '3',
          status: 'computed',
          size: String(Number.MAX_SAFE_INTEGER),
          vector: [Math.fround(1 / 3), -1, 2],
        },
        {
          id: '4',
          status: 'computed',
          size: '7',
          vector: [0.1, 0.2, 0.3].map(Math.fround),
        },
      ],
    },
  );
});

// A column of each kind a rule may add.
const kinds = {
  text: { type: 'text', description: 'A text.' },
  size: { type: 'integer', description: 'A size.' },
  bytes: { type: 'blob', description: 'Some bytes.' },
  vector: { type: 'vector', dimensions: 3, description: 'A vector.' },
} as const;

// A rule that gives the row of each id the result the test sets for its
// ref, all the inputs of a refresh in one call, so they commit in one group,
// and records the refs it computed. A ref with no result set is empty.
class Kinds extends UniformRule<string, typeof kinds, readonly ['id', 'ref']> {
  override readonly key = { name: 'id', description: 'The row.' };
  override readonly output = kinds;
  override readonly batch = 100;
  override readonly concurrency = 1;
  override readonly reads = ['id', 'ref'] as const;
  readonly results = new Map<string, RuleResult<RuleValues<typeof kinds>>>();
  readonly computed: string[] = [];

  override read(row: LoadedRow<'id' | 'ref'>) {
    return typeof row.id === 'string' && typeof row.ref === 'string'
      ? { key: row.id, input: row.ref }
      : null;
  }

  override async madeBy() {
    return 'kinds-1';
  }

  override async compute(
    refs: readonly string[],
  ): Promise<readonly RuleResult<RuleValues<typeof kinds>>[]> {
    this.computed.push(...refs);
    return refs.map((ref) => this.results.get(ref) ?? { empty: true });
  }
}

// A pipeline that copies the rows of host into _warehouse.raw_files and
// keeps the result of rule for each row in marts.kinds.
function kindsPipeline(url: string, host: FilesHost, rule: Kinds) {
  const destination = new PostgresDestination({ url });
  const target = destination.table('files');
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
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
        name: 'kinds',
        description: 'A value of each kind for each row.',
        from: [target],
        compute: rule,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// The rule columns of each row of a reading of marts.kinds, by id, each as
// text: the bytes in hex, the vector in the text of pgvector.
const kindValues =
  "SELECT id, text, size::text AS size, encode(bytes, 'hex') AS bytes, vector::text AS vector FROM marts.kinds ORDER BY id";

test('a refresh stores each column of a row as the write of one row stored it, the text, integer, bytes and vector of a computed row and the error of a failed one, with the same row hash, in one commit', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const rule = new Kinds();
  host.rows = ['a', 'b', 'c', 'd', 'e', 'f'].map((ref, index) => ({
    id: String(index + 1),
    ref,
  }));
  rule.results.set('a', {
    value: {
      text: 'naïve "quoted" \\ back\nslash 😀 \u0001',
      size: -42,
      bytes: new Uint8Array([0, 1, 0x5c, 0x78, 0xfe, 0xff]),
      vector: Vector.from([1 / 3, -1, 2]),
    },
  });
  rule.results.set('b', { value: {} });
  rule.results.set('c', {
    value: {
      text: '',
      size: Number.MAX_SAFE_INTEGER,
      bytes: new Uint8Array(),
      vector: Vector.from([1e-7, 3.4e38, -0]),
    },
  });
  rule.results.set('d', {
    value: {
      text: 'lone \ud800 surrogate',
      size: Number.MIN_SAFE_INTEGER,
      bytes: new TextEncoder().encode('\\x00'),
      vector: Vector.from([0, 0, 0]),
    },
  });
  rule.results.set('e', { error: 'e is refused' });

  await kindsPipeline(url, host, rule).run();

  assert.deepEqual(
    [
      ...(await sql`
        SELECT id, input_hash, rule, status, error, text, size::text AS size,
          encode(bytes, 'hex') AS bytes, vector::text AS vector,
          committed_in, _elt_row_hash AS version
        FROM _warehouse.raw_kinds ORDER BY id`),
    ],
    // What the write of one row stored, as the reference: a lone surrogate
    // goes as UTF-8 sends it, U+FFFD.
    [
      {
        id: '1',
        input_hash:
          'ac8d8342bbb2362d13f0a559a3621bb407011368895164b628a54f7fc33fc43c',
        rule: 'kinds-1',
        status: 'computed',
        error: null,
        text: 'naïve "quoted" \\ back\nslash 😀 \u0001',
        size: '-42',
        bytes: '00015c78feff',
        vector: '[0.33333334,-1,2]',
        committed_in: 2,
        version:
          'f1725561b352a61c4e1b04353c425fd71277b62605da10a83daaf551e0294c97',
      },
      {
        id: '2',
        input_hash:
          'c100f95c1913f9c72fc1f4ef0847e1e723ffe0bde0b36e5f36c13f81fe8c26ed',
        rule: 'kinds-1',
        status: 'computed',
        error: null,
        text: null,
        size: null,
        bytes: null,
        vector: null,
        committed_in: 2,
        version:
          '478c5d2368ad410da33ac1303da4ae902d372be49ee244249fceb1d6f83923f2',
      },
      {
        id: '3',
        input_hash:
          '879923da020d1533f4d8e921ea7bac61e8ba41d3c89d17a4d14e3a89c6780d5d',
        rule: 'kinds-1',
        status: 'computed',
        error: null,
        text: '',
        size: '9007199254740991',
        bytes: '',
        vector: '[1e-07,3.4e+38,0]',
        committed_in: 2,
        version:
          'a0f619355332b524ce63e73eed1404ee336457ff61c9359fa960e6de5fdfee47',
      },
      {
        id: '4',
        input_hash:
          '3fa5834dc920d385ca9b099c9fe55dcca163a6b256a261f8f147291b0e7cf633',
        rule: 'kinds-1',
        status: 'computed',
        error: null,
        text: 'lone \ufffd surrogate',
        size: '-9007199254740991',
        bytes: '5c783030',
        vector: '[0,0,0]',
        committed_in: 2,
        version:
          'b21e1f0c86d16f4ef23570cc76158dea86fb00dba96c4d6e09642894bb4e8bdb',
      },
      {
        id: '5',
        input_hash:
          '8c8656c5d114d7f8b2a412d2d5fd03accce3ed050624a0493734591a9666b110',
        rule: 'kinds-1',
        status: 'failed',
        error: 'e is refused',
        text: null,
        size: null,
        bytes: null,
        vector: null,
        committed_in: 2,
        version:
          '2593e77dff953a9446319a824a50b28874156445ccf95ac369d7dd5114025808',
      },
      {
        id: '6',
        input_hash:
          '30f8b180d63559f2512b744f60449e1245803dd6b6af9766e11acac8ddca0aae',
        rule: 'kinds-1',
        status: 'empty',
        error: null,
        text: null,
        size: null,
        bytes: null,
        vector: null,
        committed_in: 2,
        version:
          '51ce78726b92b27fe614ea1319993d628909e7cfc23592b762b28a2d4d9e35c2',
      },
    ],
  );
});

test('a row that a refresh replaces keeps each value of every kind in the history, so a reading before shows it, and a row made again with the values it has, such as a failure tried again beside one that now succeeds, keeps its commit', async () => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const marts = new PostgresDestination({ url });
  const host = new FilesHost();
  const rule = new Kinds();
  const pipeline = kindsPipeline(url, host, rule);
  host.rows = [
    { id: '1', ref: 'a' },
    { id: '2', ref: 'b' },
    { id: '3', ref: 'e' },
    { id: '4', ref: 'g' },
  ];
  rule.results.set('e', { error: 'e is refused' });
  rule.results.set('g', { error: 'g is refused' });
  rule.results.set('a', {
    value: {
      text: 'first',
      size: 1,
      bytes: new Uint8Array([1]),
      vector: Vector.from([1, 0, 0]),
    },
  });
  rule.results.set('b', {
    value: {
      text: 'kept',
      size: 2,
      bytes: new Uint8Array([2]),
      vector: Vector.from([0, 1, 0]),
    },
  });
  rule.results.set('a2', {
    value: {
      text: 'second',
      size: 3,
      bytes: new Uint8Array([3]),
      vector: Vector.from([0, 0, 1]),
    },
  });
  await pipeline.run();
  const positions = await marts.positions();
  if ('expired' in positions) assert.fail(positions.expired);
  const before = positions.at(-1);
  const commits = async () =>
    new Map(
      (
        await sql<
          { id: string; committed_in: number }[]
        >`SELECT id, committed_in FROM _warehouse.raw_kinds`
      ).map(({ id, committed_in }) => [id, committed_in]),
    );
  const first = await commits();
  host.rows = [
    { id: '1', ref: 'a2' },
    { id: '2', ref: 'b' },
    { id: '3', ref: 'e' },
    { id: '4', ref: 'g' },
  ];
  rule.results.set('g', {
    value: {
      text: 'fixed',
      size: 4,
      bytes: new Uint8Array([4]),
      vector: Vector.from([1, 1, 1]),
    },
  });
  rule.computed.length = 0;

  await pipeline.run();

  const then = await marts.reading(before);
  if ('expired' in then) assert.fail(then.expired);
  await using _then = then;
  const now = await marts.reading();
  if ('expired' in now) assert.fail(now.expired);
  await using _now = now;
  const second = await commits();
  assert.deepEqual(
    {
      then: [...(await then.sql.unsafe(kindValues))],
      now: [...(await now.sql.unsafe(kindValues))],
      computed: rule.computed.toSorted(),
      kept: ['1', '2', '3', '4'].filter(
        (id) => second.get(id) === first.get(id),
      ),
    },
    {
      then: [
        { id: '1', text: 'first', size: '1', bytes: '01', vector: '[1,0,0]' },
        { id: '2', text: 'kept', size: '2', bytes: '02', vector: '[0,1,0]' },
        { id: '3', text: null, size: null, bytes: null, vector: null },
        { id: '4', text: null, size: null, bytes: null, vector: null },
      ],
      now: [
        { id: '1', text: 'second', size: '3', bytes: '03', vector: '[0,0,1]' },
        { id: '2', text: 'kept', size: '2', bytes: '02', vector: '[0,1,0]' },
        { id: '3', text: null, size: null, bytes: null, vector: null },
        { id: '4', text: 'fixed', size: '4', bytes: '04', vector: '[1,1,1]' },
      ],
      computed: ['a2', 'e', 'g'],
      kept: ['2', '3'],
    },
  );
});

const spoken = { loud: { type: 'text', description: 'The id.' } } as const;

// A rule that fails on every input, so each refresh tries each again and writes
// the row that is stored.
class Mute extends UniformRule<string, typeof spoken, readonly ['id']> {
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = spoken;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    return 'mute-1';
  }

  override async compute(inputs: readonly string[]) {
    return inputs.map(() => ({ error: 'no voice' }));
  }
}

// A run of a process that makes only the dataset name, of the rows of a query.
function runMute(url: string, name: string, query: string) {
  const into = new PostgresDestination({ url });
  const ids = new View({
    into,
    name: `${name}_ids`,
    description: 'Some notes.',
    columns: { id: 'Note id.' },
    sql: query,
  });
  return new Pipeline<PostgresTable>({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [],
    derived: [
      ids,
      new ComputedDataset({
        into,
        name,
        description: 'What each note says.',
        from: [ids],
        compute: new Mute(),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
}

// The sessions of refreshes that wait for a lock, each with those that it waits
// for.
const waitingRefreshes = (sql: postgres.Sql) => sql<
  { pid: number; by: number[] }[]
>`
  SELECT pid, pg_blocking_pids(pid) AS by FROM pg_stat_activity
  WHERE datname = current_database() AND application_name = 'elt'
    AND wait_event_type = 'Lock'`;

// How many deadlocks Postgres found in the database.
const foundDeadlocks = async (sql: postgres.Sql) =>
  (
    await sql<{ deadlocks: number }[]>`
      SELECT deadlocks::int FROM pg_stat_database
      WHERE datname = current_database()`
  )[0]?.deadlocks;

test('two runs that make one dataset at once in a database that does not have it both succeed', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // No rows: of two refreshes that both write one, the older fails, as a
  // dataset refreshes one at a time.
  const run = () => runMute(url, 'said', "SELECT 'a' AS id WHERE false");
  // A refresh that made its table waits here, before it commits.
  const locker = await client(url, clients).reserve();
  clients.defer(() => locker.release());
  await locker`BEGIN`;
  await locker`LOCK TABLE _warehouse._elt_shapes IN SHARE MODE`;
  const runs = [run(), run()];
  const ended = Promise.allSettled(runs);
  try {
    await waitFor(
      async () => assert.equal((await waitingRefreshes(sql)).length, 2),
      { signal: t.signal },
    );
  } finally {
    await locker`ROLLBACK`;
    await ended;
  }

  await Promise.all(runs);
  assert.deepEqual([...(await sql`SELECT id FROM marts.said`)], []);
});

test('of two runs that prepare one dataset at once, the second waits for the first alone and both succeed, while a run of another dataset waits for neither', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const run = (name: string) => runMute(url, name, "SELECT 'a' AS id");
  await run('said');
  const locker = await client(url, clients).reserve();
  clients.defer(() => locker.release());
  const [{ pid } = { pid: 0 }] = await locker<
    { pid: number }[]
  >`SELECT pg_backend_pid() AS pid`;
  await locker`BEGIN`;
  await locker`COMMENT ON VIEW marts.said IS 'held'`;
  const runs = [run('said'), run('said')];
  const ended = Promise.allSettled(runs);
  let waiting: { pid: number; by: number[] }[] = [];
  try {
    await waitFor(
      async () => {
        waiting = [...(await waitingRefreshes(sql))];
        assert.equal(waiting.length, 2);
      },
      { signal: t.signal },
    );
    await untilAborted(run('heard'), t.signal);
  } finally {
    await locker`ROLLBACK`;
    await ended;
  }

  await Promise.all(runs);
  const first = waiting.find(({ by }) => by.includes(pid));
  const second = waiting.find((session) => session !== first);
  // A run tries a refresh that a deadlock ended again, so it succeeds too.
  assert.deepEqual(
    {
      first: first?.by,
      second: second?.by,
      deadlocks: await foundDeadlocks(sql),
    },
    { first: [pid], second: [first?.pid], deadlocks: 0 },
  );
});

test('a clear waits for a refresh that prepares the dataset under a changed declaration, and does not deadlock with it', async (t) => {
  await using database = await vectorDatabases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const host = new FilesHost();
  const measure = new Measure(3);
  const destination = new PostgresDestination({ url });
  host.rows = [{ id: '1', ref: 'a.txt' }];
  measure.answers.set('a.txt', { size: 1, vector: Vector.from([1, 0, 0]) });
  await measuresPipeline(destination, url, host, measure, [
    { type: 'btree', columns: ['size'] },
  ]).run();
  const changed = measuresPipeline(destination, url, host, measure);
  // The refresh stops here, after it locked the history and before it drops the
  // index.
  const locker = await client(url, clients).reserve();
  clients.defer(() => locker.release());
  await locker`BEGIN`;
  await locker`COMMENT ON VIEW marts.measures IS 'held'`;
  const waiting = (count: number) =>
    waitFor(
      async () => assert.equal((await waitingRefreshes(sql)).length, count),
      { signal: t.signal },
    );
  const running = changed.run();
  // The clear closes the load of the refresh, so the refresh may fail.
  running.catch(() => {});
  let clearing: Promise<void> | undefined;
  try {
    await waiting(1);
    clearing = changed.clear();
    clearing.catch(() => {});
    await waiting(2);
  } finally {
    await locker`ROLLBACK`;
    await Promise.allSettled([running, clearing]);
  }

  await clearing;
  assert.deepEqual(
    {
      rows: [...(await sql`SELECT ref FROM marts.measures`)],
      deadlocks: await foundDeadlocks(sql),
    },
    { rows: [], deadlocks: 0 },
  );
});
