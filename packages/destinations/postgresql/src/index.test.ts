import assert from 'node:assert/strict';
import { hash } from 'node:crypto';
import { EventEmitter, on } from 'node:events';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { TcpEndpoint } from '@zukhruf/net';
import { HttpServer } from '@zukhruf/net/http';
import { test } from '@zukhruf/parameterized-test';
import { ClosedWorld } from '@zukhruf/snapshot-differential';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  CopyConfiguration,
  DocumentParser,
  Gauge,
  LocalFiles,
  type Partition,
  type PartitionStates,
  Pipeline,
  type PipelineClock,
  PipelineError,
  type Properties,
  Source,
  type SourceMessage,
  Stream,
  type StreamSchema,
  type Upstream,
  diffSnapshot,
} from '@eltjs/elt';

import {
  PostgresColumns,
  PostgresDestination,
  PostgresSyncHistory,
} from './index.ts';
import { PostgresLoad } from './postgres-load.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

// The upstream of a test source, which the test fills before a watch and
// writes again at each of the next checks, as many times as writes says: a
// watch finds it changed at its first check and at each write, and unchanged
// after.
class UpstreamGauge extends Gauge<number> {
  readonly #writes: number;
  #reads = 0;

  constructor(writes: number) {
    super();
    this.#writes = writes;
  }

  protected async read(): Promise<number> {
    const read = this.#reads;
    this.#reads += 1;
    return Math.min(read, this.#writes);
  }
}

// The change signal of streams whose upstream the test filled.
const filled = (streams: readonly Stream[]): ChangeSignal[] => [
  { gauge: new UpstreamGauge(0), streams, interval: 1000, timeout: 1000 },
];

// A source whose upstream is current whenever it is read.
abstract class LiveSource<
  Context extends AsyncDisposable = AsyncDisposable,
> extends Source<Context> {
  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }
}

const databases = warehouseDatabases(
  new Postgres({
    environment: process.env,
  }),
);

// Emits whatever the test sets on `messages`, then an empty checkpoint.
class Messages extends LiveSource {
  override coverage() {
    return { description: 'test', selection: {} };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  messages: SourceMessage[] = [];
  extracted = 0;
  readonly stream: Stream;
  readonly identity: string;
  protected readonly catalog: Catalog;
  constructor(stream: Stream, identity = 'test') {
    super();
    this.stream = stream;
    this.identity = identity;
    this.catalog = new Catalog([stream]);
  }
  override changeSignals(streams: readonly Stream[]) {
    return filled(streams);
  }
  protected override async *extract(configuration: CopyConfiguration) {
    this.extracted++;
    yield* this.messages;
    if (configuration.syncMode === 'incremental')
      yield { type: 'STATE' as const, stream: this.stream.name, state: {} };
  }
}

const rows = (stream: Stream, data: readonly object[]): SourceMessage[] =>
  data.map((row) => ({ stream: stream.name, data: row }));

test('two loads into one schema commit side by side across their commits, and readers keep reading', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = (name: string) =>
    new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description: 'A test record.',
        properties: { id: { type: 'string', description: 'Record id.' } },
      },
      supportedSyncModes: ['full_refresh'],
    });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  // A second load on the same schema stands in for another replication's run.
  await using first = await destination.load({
    clock: globalThis,
    connection: 'docs',
    signal: new AbortController().signal,
  });
  await using second = await destination.load({
    clock: globalThis,
    connection: 'notes',
    signal: new AbortController().signal,
  });
  await using docsStage = await first.prepare(
    new CopyConfiguration(stream('docs'), {
      syncMode: 'full_refresh',
      destinationSyncMode: 'overwrite',
    }),
    destination.table('docs'),
    { writer: 'docs', reloading: false },
  );
  await using notesStage = await second.prepare(
    new CopyConfiguration(stream('notes'), {
      syncMode: 'full_refresh',
      destinationSyncMode: 'overwrite',
    }),
    destination.table('notes'),
    { writer: 'notes', reloading: false },
  );
  const count = async (table: string) =>
    (
      await sql.unsafe<{ n: number }[]>(
        `SELECT count(*)::int AS n FROM marts.${table}`,
      )
    )[0]?.n;

  await docsStage.apply({ type: 'RECORD', data: { id: 'a' } });
  await docsStage.commit();
  await notesStage.apply({ type: 'RECORD', data: { id: 'a' } });
  const whileStaged = await count('docs');
  await notesStage.commit();
  await docsStage.apply({ type: 'RECORD', data: { id: 'b' } });
  await docsStage.commit();

  assert.deepEqual(
    [whileStaged, await count('docs'), await count('notes')],
    [1, 2, 1],
  );
});

test('Postgres stores per-field attachment references and reconciles only the files that its committed rows and the rows of their history retain, and a clear forgets them', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-local-pg-');

  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const path = join(scratch.path, 'source.txt');
  await writeFile(path, 'original');
  const directories = [
    join(scratch.path, 'originals'),
    join(scratch.path, 'copies'),
  ] as const;
  const files = directories.map((directory) => new LocalFiles({ directory }));
  const stream = new Stream({
    name: 'docs',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'integer', description: 'Record version.' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    emitsDeletes: true,
    supportsFileTransfer: true,
  });
  const source = new Messages(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const copy = new Copy(
    stream,
    destination.table('docs', (c) => [
      c.text('id'),
      c.integer('version'),
      ...files.map((store, i) =>
        c.text(`ref${i}`).from(stream.file.store(store)),
      ),
    ]),
    {
      id: 'docs',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
      cursorField: 'version',
    },
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [copy],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const loaded = async () => [
    ...(await sql.unsafe<Record<string, unknown>[]>(
      'SELECT id, ref0, ref1 FROM marts.docs ORDER BY id',
    )),
  ];
  const storedFiles = async (directory: string) =>
    (await readdir(directory, { recursive: true, withFileTypes: true })).filter(
      (entry) => entry.isFile(),
    );
  const fileRecord = (version: number): SourceMessage => ({
    stream: 'docs',
    data: { id: 'a', version },
    file: path,
  });
  source.messages = [
    fileRecord(2),
    { stream: 'docs', data: { id: 'b', version: 1 }, file: null },
  ];
  await pipeline.run();
  const [first, unavailable] = await loaded();
  assert.ok(first);
  assert.equal(unavailable?.ref0, null);
  assert.equal(unavailable.ref1, null);
  for (const i of [0, 1] as const) {
    assert.equal(
      await readFile(join(directories[i], String(first[`ref${i}`])), 'utf8'),
      'original',
    );
    assert.equal((await storedFiles(directories[i])).length, 1);
  }
  assert.notEqual(first.ref0, first.ref1);

  await pipeline.run();
  assert.deepEqual(await loaded(), [first, unavailable]);
  await writeFile(path, 'rejected');
  source.messages = [fileRecord(1)];
  await pipeline.run();
  assert.deepEqual(await loaded(), [first, unavailable]);
  for (const directory of directories)
    assert.equal((await storedFiles(directory)).length, 1);
  // A database failure must preserve both prior references and their bytes.
  await sql.unsafe(
    'ALTER TABLE _warehouse.raw_docs ADD CONSTRAINT reject_three CHECK (version <> 3)',
  );
  source.messages = [fileRecord(3)];
  await assert.rejects(pipeline.run(), PipelineError);
  for (const i of [0, 1] as const)
    assert.equal(
      await readFile(join(directories[i], String(first[`ref${i}`])), 'utf8'),
      'original',
    );
  await sql.unsafe(
    'ALTER TABLE _warehouse.raw_docs DROP CONSTRAINT reject_three',
  );
  await writeFile(path, 'replacement');
  await pipeline.run();
  const [replacement] = await loaded();
  assert.ok(replacement);
  for (const i of [0, 1] as const) {
    assert.equal(
      await readFile(
        join(directories[i], String(replacement[`ref${i}`])),
        'utf8',
      ),
      'replacement',
    );
    // The history keeps each version that a later commit replaced or
    // removed, and so its file.
    assert.equal(
      await readFile(join(directories[i], String(first[`ref${i}`])), 'utf8'),
      'original',
    );
    assert.equal((await storedFiles(directories[i])).length, 2);
  }
  source.messages = [
    { type: 'DELETE', stream: 'docs', key: { id: 'a' }, cursor: 4 },
  ];
  await pipeline.run();
  for (const i of [0, 1] as const) {
    assert.equal(
      await readFile(
        join(directories[i], String(replacement[`ref${i}`])),
        'utf8',
      ),
      'replacement',
    );
    assert.equal((await storedFiles(directories[i])).length, 2);
  }
  source.messages = [fileRecord(4)];
  await pipeline.run();
  await pipeline.clear();
  assert.equal((await loaded()).length, 0);
  for (const directory of directories)
    assert.equal((await storedFiles(directory)).length, 0);
});

test('a renamed stored-file column keeps its stored files through later commits', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-renamed-pg-');

  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const path = join(scratch.path, 'source.txt');
  await writeFile(path, 'original');
  const directory = join(scratch.path, 'files');
  const store = new LocalFiles({ directory });
  const stream = new Stream({
    name: 'docs',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'integer', description: 'Record version.' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    emitsDeletes: true,
    supportsFileTransfer: true,
  });
  const source = new Messages(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(
            stream,
            destination.table('docs', (c) => [
              c.text('id'),
              c.integer('version'),
              c.text('Stored Ref').from(stream.file.store(store)),
            ]),
            {
              id: 'docs',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
              cursorField: 'version',
            },
          ),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const stored = async (id: string) =>
    (
      await sql<
        { ref: string }[]
      >`SELECT "Stored_Ref" AS ref FROM marts.docs WHERE id = ${id}`
    )[0]?.ref;

  source.messages = [
    { stream: 'docs', data: { id: 'a', version: 1 }, file: path },
  ];
  await pipeline.run();
  source.messages = [
    { stream: 'docs', data: { id: 'b', version: 1 }, file: null },
  ];
  await pipeline.run();

  assert.equal(
    await readFile(join(store.directory, String(await stored('a'))), 'utf8'),
    'original',
  );
});

test('schema annotations follow each copy, including projections, append history and revised descriptions', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const titleDescription =
    "The owner's title.\nLiteral \\paths and '; DROP TABLE notes; -- stay text.";
  const schema = {
    type: 'object',
    description: 'A source record represents one note.',
    properties: {
      id: { type: 'string', description: 'The source note identifier.' },
      title: { type: 'string', description: titleDescription },
      body: { type: 'string', description: 'The note body.' },
    },
    required: ['id', 'title', 'body'],
  } satisfies StreamSchema;
  const stream = new Stream({
    name: 'notes',
    jsonSchema: schema,
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const source = new Messages(stream);
  const record = { id: 'note-1', title: 'A note', body: 'Its body' };
  source.messages = rows(stream, [record]);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const titles = destination.table('note"titles', (c) => [
    c.text('id').notNull(),
    c.text('title'),
  ]);
  const full = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [new Copy(stream, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const history = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, titles, {
            syncMode: 'full_refresh',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await full.run();
  await history.run();
  await history.run();
  const comments = async (table: string) => {
    const found = await sql<
      { relation: string; name: string; description: string | null }[]
    >`
      SELECT obj_description(c.oid, 'pg_class') AS relation, a.attname AS name,
        col_description(c.oid, a.attnum) AS description
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      WHERE n.nspname = 'marts' AND c.relname = ${table}`;
    const [first] = found;
    assert.ok(first, table);
    return {
      relation: first.relation,
      columns: Object.fromEntries(
        found.map((row) => [row.name, row.description]),
      ),
    };
  };
  const allComments = await comments('notes');
  const titleComments = await comments(titles.name);
  assert.ok(allComments.relation.includes(schema.description));
  assert.match(allComments.relation, /overwrite/);
  assert.match(titleComments.relation, /append/);
  assert.match(titleComments.relation, /source keys may repeat/);
  assert.equal(allComments.columns.id, schema.properties.id.description);
  assert.equal(allComments.columns.title, titleDescription);
  assert.equal(allComments.columns.body, schema.properties.body.description);
  assert.equal(titleComments.columns.id, schema.properties.id.description);
  assert.equal(titleComments.columns.title, titleDescription);
  assert.equal(Object.hasOwn(titleComments.columns, 'body'), false);
  assert.match(
    String(allComments.columns.loaded_at),
    /not.*source.*modification/i,
  );
  assert.deepEqual(
    [...(await sql`SELECT id, title, body FROM marts.notes`)].map((row) => ({
      ...row,
    })),
    [record],
  );
  assert.equal(
    (await sql`SELECT count(*)::int AS n FROM marts.${sql(titles.name)}`)[0]?.n,
    2,
  );

  const revised = new Stream({
    name: stream.name,
    jsonSchema: {
      ...schema,
      description: 'Revised source meaning.',
      properties: {
        ...schema.properties,
        title: { type: 'string', description: 'Revised title.' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const revisedSource = new Messages(revised);
  revisedSource.messages = rows(revised, [record]);
  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: revisedSource,
        destination,
        steps: [new Copy(revised, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
  const revisedComments = await comments('notes');
  assert.ok(revisedComments.relation.includes('Revised source meaning.'));
  assert.equal(revisedComments.columns.title, 'Revised title.');
  assert.equal((await comments(titles.name)).columns.title, titleDescription);

  // A stream without a properties schema leaves each column of an explicit
  // target undescribed, so its reader view is refused before any load.
  const unschematized = new Stream({
    name: stream.name,
    jsonSchema: { type: 'object' },
    supportedSyncModes: ['full_refresh'],
  });
  const plainSource = new Messages(unschematized);
  plainSource.messages = rows(unschematized, [record]);
  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source: plainSource,
          destination,
          steps: [new Copy(unschematized, titles)],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    new RegExp(
      `Reader view marts\\.${titles.name} needs JSON Schema descriptions for the stream, id, title of stream notes`,
    ),
  );
  assert.equal(plainSource.extracted, 0);
  assert.equal(
    (await sql`SELECT count(*)::int AS n FROM marts.${sql(titles.name)}`)[0]?.n,
    2,
  );
});

void test.each(
  [null, 1, 'bad\0text', '\ud800'].flatMap((invalid) =>
    [true, false].map((atRoot) => ({ invalid, atRoot })),
  ),
  ({ invalid, atRoot }) =>
    test(`the invalid schema annotation ${JSON.stringify(invalid)} on the ${atRoot ? 'stream' : 'field'} fails before extraction or storage access`, async () => {
      await using database = await databases.database();
      const history = new PostgresSyncHistory({
        url: database.connectionString,
      });
      const destination = new PostgresDestination({
        url: 'postgres://unused/unused',
      });
      const stream = new Stream({
        name: 'items',
        // @ts-expect-error -- null and 1 are deliberately mistyped descriptions the destination must reject
        jsonSchema: atRoot
          ? {
              type: 'object',
              description: invalid,
              properties: { id: { type: 'string' } },
            }
          : {
              type: 'object',
              properties: { id: { type: 'string', description: invalid } },
            },
        supportedSyncModes: ['full_refresh'],
      });
      const source = new Messages(stream);
      await assert.rejects(
        new Pipeline({
          clock: globalThis,
          history,
          connections: [
            new Connection({
              name: 'test',
              source,
              destination,
              steps: [new Copy(stream, destination.table('items'))],
            }),
          ],
          admission: new SemaphoreSlim(1),
        }).run(),
        /JSON Schema description/,
      );
      assert.equal(source.extracted, 0);
    }),
);

test('file text survives replay, replacement and deletion with checkpoints', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  await using scratch = await new TemporaryFiles().directory(
    'elt-postgres-files-',
  );
  const file = join(scratch.path, 'note.txt');
  const empty = join(scratch.path, 'empty.txt');
  const text = 'note text';
  await writeFile(file, text);
  await writeFile(empty, '');
  class TextParser extends DocumentParser {
    constructor() {
      super('test-text');
    }
    override parse(path: string) {
      return readFile(path, 'utf8');
    }
  }
  const stream = new Stream({
    name: 'attachments',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'integer', description: 'Record version.' },
      },
      required: ['id', 'version'],
    },
    supportedSyncModes: ['full_refresh', 'incremental'],
    primaryKey: ['id'],
    supportsFileTransfer: true,
    emitsDeletes: true,
  });
  const source = new Messages(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const table = destination.table('attachments', (c) => [
    c.text('id'),
    c.integer('version'),
    c.text('content').from(stream.file).parse(new TextParser()),
  ]);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, table, {
            id: 'attachments',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
            cursorField: 'version',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  source.messages = [
    { stream: stream.name, data: { id: 'note', version: 1 }, file },
    { stream: stream.name, data: { id: 'empty', version: 1 }, file: empty },
    { stream: stream.name, data: { id: 'missing', version: 1 }, file: null },
  ];
  await pipeline.run();
  const comments = await sql<{ name: string; description: string | null }[]>`
    SELECT a.attname AS name, col_description(a.attrelid, a.attnum) AS description
    FROM pg_attribute a WHERE a.attrelid = 'marts.attachments'::regclass AND a.attnum > 0`;
  const descriptions = Object.fromEntries(
    comments.map((row) => [row.name, row.description]),
  );
  assert.match(String(descriptions.content), /test-text/);
  assert.match(String(descriptions.content), /NULL.*no text/);
  const initial = await sql<
    { id: string; content: string | null; loaded_at: Date }[]
  >`SELECT id, content, loaded_at FROM marts.attachments ORDER BY id`;
  assert.deepEqual(
    initial.map(({ id, content }) => ({ id, content })),
    [
      { id: 'empty', content: '' },
      { id: 'missing', content: null },
      { id: 'note', content: text },
    ],
  );

  // The cursor guard rejects these replays.
  await pipeline.run();
  assert.deepEqual(
    await sql`SELECT id, content, loaded_at FROM marts.attachments ORDER BY id`,
    initial,
  );
  assert.equal(
    (
      await sql`SELECT count(*)::int AS n FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL`
    )[0]?.n,
    1,
  );

  await writeFile(file, 'updated');
  source.messages = [
    { stream: stream.name, data: { id: 'note', version: 2 }, file },
    { type: 'DELETE', stream: stream.name, key: { id: 'empty' }, cursor: 2 },
  ];
  await pipeline.run();
  assert.equal(
    (await sql`SELECT content FROM marts.attachments WHERE id = 'note'`)[0]
      ?.content,
    'updated',
  );
  assert.deepEqual(
    (
      await sql<{ id: string }[]>`SELECT id FROM marts.attachments ORDER BY id`
    ).map(({ id }) => id),
    ['missing', 'note'],
  );

  // A failed record discards the rows already staged by this uncommitted
  // batch.
  source.messages = [
    { stream: stream.name, data: { id: 'note', version: 3 }, file: empty },
    { stream: stream.name, data: { id: 'bad', version: 'invalid' }, file },
  ];
  await assert.rejects(pipeline.run(), PipelineError);
  assert.equal(
    (await sql`SELECT content FROM marts.attachments WHERE id = 'note'`)[0]
      ?.content,
    'updated',
  );

  await pipeline.clear();
  assert.equal(
    (await sql`SELECT count(*)::int AS n FROM marts.attachments`)[0]?.n,
    0,
  );
  assert.equal(
    (
      await sql`SELECT count(*)::int AS n FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL`
    )[0]?.n,
    0,
  );
});

test('a copy creates its schema and a table typed from the stream schema', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        count: { type: 'integer', description: 'The count field.' },
        ratio: { type: ['number', 'null'], description: 'The ratio field.' },
        done: { type: 'boolean', description: 'The done field.' },
        on: { type: 'string', format: 'date', description: 'The on field.' },
        at: {
          type: 'string',
          format: 'date-time',
          description: 'The at field.',
        },
        note: { type: 'string', description: 'The note field.' },
      },
      required: ['id', 'count', 'ratio', 'done', 'on', 'at'],
    },
    supportedSyncModes: ['full_refresh'],
  });
  const source = new Messages(stream);
  source.messages = rows(stream, [
    {
      id: 'a',
      count: 9007199254740991,
      ratio: 0.25,
      done: true,
      on: '2024-02-29',
      at: '2025-01-02T03:04:05.006Z',
      note: 'x',
    },
    {
      id: 'b',
      count: -1,
      ratio: null,
      done: false,
      on: '2025-12-31',
      at: '2025-01-02T00:00:00.000Z',
    },
  ]);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });

  const [result] = await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [new Copy(stream, destination.table('Items'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.equal(result?.count, 2);
  assert.deepEqual(
    await sql`SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = '_warehouse' AND table_name = 'raw_Items' ORDER BY ordinal_position`.then(
      (columns) => columns.map((column) => ({ ...column })),
    ),
    [
      { column_name: 'id', data_type: 'text', is_nullable: 'YES' },
      { column_name: 'count', data_type: 'bigint', is_nullable: 'YES' },
      {
        column_name: 'ratio',
        data_type: 'double precision',
        is_nullable: 'YES',
      },
      { column_name: 'done', data_type: 'boolean', is_nullable: 'YES' },
      { column_name: 'on', data_type: 'date', is_nullable: 'YES' },
      {
        column_name: 'at',
        data_type: 'timestamp with time zone',
        is_nullable: 'YES',
      },
      { column_name: 'note', data_type: 'text', is_nullable: 'YES' },
      {
        column_name: 'loaded_at',
        data_type: 'timestamp with time zone',
        is_nullable: 'NO',
      },
      { column_name: 'committed_in', data_type: 'integer', is_nullable: 'NO' },
      { column_name: '_elt_row_hash', data_type: 'text', is_nullable: 'YES' },
    ],
  );
  assert.deepEqual(
    await sql`SELECT id, count::text, ratio, done, "on"::text, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS at, note, loaded_at = min(loaded_at) OVER () AS one_load FROM marts."Items" ORDER BY id`.then(
      (loaded) => loaded.map((row) => ({ ...row })),
    ),
    [
      {
        id: 'a',
        count: '9007199254740991',
        ratio: 0.25,
        done: true,
        on: '2024-02-29',
        at: '2025-01-02T03:04:05.006Z',
        note: 'x',
        one_load: true,
      },
      {
        id: 'b',
        count: '-1',
        ratio: null,
        done: false,
        on: '2025-12-31',
        at: '2025-01-02T00:00:00.000Z',
        note: null,
        one_load: true,
      },
    ],
  );
  assert.equal(destination.location(destination.table('Items')), 'raw_Items');
});

test('overwrite replaces rows while readers keep seeing the previous load', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
      required: ['id'],
    },
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const load = (source: Source) =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [new Copy(stream, destination.table('items'))],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  const first = new Messages(stream);
  first.messages = rows(stream, [{ id: 'old-1' }, { id: 'old-2' }]);
  await load(first);

  let seenDuringLoad: string[] = [];
  class Slow extends Messages {
    protected override async *extract(configuration: CopyConfiguration) {
      yield* super.extract(configuration);
      const reader = await sql.reserve();
      try {
        await reader`SET lock_timeout = '1s'`;
        seenDuringLoad = (
          await reader`SELECT id FROM marts.items ORDER BY id`
        ).map((row) => String(row.id));
      } finally {
        reader.release();
      }
    }
  }
  const second = new Slow(stream);
  second.messages = rows(stream, [{ id: 'new' }]);
  await load(second);

  assert.deepEqual(seenDuringLoad, ['old-1', 'old-2']);
  assert.deepEqual(
    (await sql<{ id: string }[]>`SELECT id FROM marts.items`).map(
      (row) => row.id,
    ),
    ['new'],
  );
});

test('append keeps every load', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'events',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
      required: ['id'],
    },
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const source = new Messages(stream);
  source.messages = rows(stream, [{ id: 'a' }]);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, destination.table('events'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  await pipeline.run();

  assert.deepEqual(
    (await sql<{ id: string }[]>`SELECT id FROM marts.events`).map(
      (row) => row.id,
    ),
    ['a', 'a'],
  );
});

test('cursor_newer keeps the greatest cursor by byte order; replace keeps the newest extraction', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'versions',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'string', description: 'Record version.' },
        name: { type: 'string', description: 'Display name.' },
      },
      required: ['id', 'version', 'name'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const load = (
    table: string,
    dedupPolicy: 'cursor_newer' | 'replace',
    data: object[],
  ) => {
    const source = new Messages(stream);
    source.messages = rows(stream, data);
    return new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table(table), {
              id: table,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
              cursorField: 'version',
              dedupPolicy,
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  };
  const names = async (table: string) =>
    Object.fromEntries(
      (
        await sql.unsafe<{ id: string; name: string }[]>(
          `SELECT id, name FROM marts.${table} ORDER BY id`,
        )
      ).map((row) => [row.id, row.name]),
    );
  // 'B' sorts before 'a' by bytes but after it in most locales.
  const first = [
    { id: 'x', version: 'a', name: 'x-first' },
    { id: 'x', version: 'B', name: 'x-older' },
    { id: 'x', version: 'a', name: 'x-tie' },
    { id: 'y', version: 'a', name: 'y-first' },
  ];

  await load('newer', 'cursor_newer', first);
  await load('newer', 'cursor_newer', [
    { id: 'y', version: 'b', name: 'y-second' },
    { id: 'x', version: 'B', name: 'x-replayed' },
  ]);
  await load('restated', 'replace', first);
  await load('restated', 'replace', [
    { id: 'y', version: 'B', name: 'y-restated' },
  ]);
  const many = Array.from({ length: 2500 }, (_, index) => ({
    id: String(index % 1200),
    version: 'v',
    name: `row-${index}`,
  }));
  await load('many', 'replace', many);

  assert.deepEqual(await names('newer'), { x: 'x-first', y: 'y-second' });
  assert.deepEqual(await names('restated'), {
    x: 'x-tie',
    y: 'y-restated',
  });
  const [comments] = await sql<{ newer: string; restated: string }[]>`
    SELECT obj_description('marts.newer'::regclass, 'pg_class') AS newer,
      obj_description('marts.restated'::regclass, 'pg_class') AS restated`;
  assert.match(String(comments?.newer), /Copy key: id/);
  assert.match(
    String(comments?.newer),
    /greatest version wins; equal cursors retain the first/,
  );
  assert.match(String(comments?.newer), /Text cursors compare by byte order/);
  assert.match(String(comments?.restated), /newest extracted record wins/);
  const loaded = await names('many');
  assert.equal(Object.keys(loaded).length, 1200);
  assert.equal(loaded['0'], 'row-2400');
  // 1199 recurs at 2399, one batch later.
  assert.equal(loaded['1199'], 'row-2399');
});

test('deletions remove keyed rows in source order', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        day: { type: 'string', format: 'date', description: 'The day field.' },
        id: { type: 'integer', description: 'Record id.' },
        name: { type: 'string', description: 'Display name.' },
      },
      required: ['day', 'id', 'name'],
    },
    primaryKey: ['day', 'id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  const source = new Messages(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, destination.table('items'), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  source.messages = rows(stream, [
    { day: '2026-01-01', id: 1, name: 'one' },
    { day: '2026-01-01', id: 2, name: 'two' },
  ]);
  await pipeline.run();

  source.messages = [
    { stream: 'items', data: { day: '2026-01-01', id: 3, name: 'three' } },
    { type: 'DELETE', stream: 'items', key: { day: '2026-01-01', id: 3 } },
    { type: 'DELETE', stream: 'items', key: { day: '2026-01-01', id: 1 } },
    { type: 'DELETE', stream: 'items', key: { day: '2026-01-02', id: 2 } },
  ];
  const [result] = await pipeline.run();

  assert.deepEqual(
    { count: result?.count, deleted: result?.deleted },
    { count: 1, deleted: 3 },
  );
  assert.deepEqual(
    (
      await sql<{ name: string }[]>`SELECT name FROM marts.items ORDER BY id`
    ).map((row) => row.name),
    ['two'],
  );
});

test('a source failure commits nothing: no table, rows or owner', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
      required: ['id'],
    },
    supportedSyncModes: ['full_refresh'],
  });
  class Failing extends Messages {
    protected override async *extract(configuration: CopyConfiguration) {
      yield* super.extract(configuration);
      throw new Error('source broke');
    }
  }
  const source = new Failing(stream);
  source.messages = rows(stream, [{ id: 'a' }]);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });

  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [new Copy(stream, destination.table('items'))],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    /source broke/,
  );

  assert.deepEqual(
    [
      ...(await sql`SELECT to_regclass('_warehouse.raw_items') AS raw, to_regclass('marts.items') AS view, (SELECT count(*)::int FROM _warehouse._elt_writers) AS owners`),
    ],
    [{ raw: null, view: null, owners: 0 }],
  );
});

test('a table has one writer, even when another loads only its own partitions', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'records',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        owner: { type: 'string', description: 'The owner field.' },
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'integer', description: 'Record version.' },
      },
      required: ['owner', 'id', 'version'],
    },
    primaryKey: ['owner', 'id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    partitionKey: ['owner'],
  });
  class Owned extends Messages {
    readonly owner: string;
    constructor(owner: string) {
      super(stream, owner);
      this.owner = owner;
      this.messages = rows(stream, [{ owner, id: '1', version: 1 }]);
    }
    protected override partitions() {
      return [{ owner: this.owner }];
    }
  }
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const upsert = (id: string, source: Owned) =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('records'), {
              id,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
              cursorField: 'version',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  const other = new Owned('b');
  const late = new Owned('c');

  await upsert('a', new Owned('a'));
  await upsert('a', new Owned('a'));
  await assert.rejects(
    upsert('b', other),
    /Target records is written by \{"copy":"a"\}; \{"copy":"b"\} cannot write it/,
  );
  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source: late,
          destination,
          steps: [new Copy(stream, destination.table('records'))],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    /\{"source":"c","stream":"records"\} cannot write it/,
  );

  assert.equal(other.extracted + late.extracted, 0);
  assert.deepEqual(
    (
      await sql<
        { owner: string }[]
      >`SELECT owner FROM marts.records ORDER BY owner`
    ).map((row) => row.owner),
    ['a'],
  );
  await sql`DROP TABLE _warehouse.raw_records CASCADE`;
  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: late,
        destination,
        steps: [new Copy(stream, destination.table('records'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
  assert.equal(late.extracted, 1);
});

test('an overwrite rebuilds a table whose key column is stored as another type rather than converting it, and a changed key rebuilds the index', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        kind: { type: 'string', description: 'The kind field.' },
        version: { type: 'integer', description: 'Record version.' },
      },
      required: ['id', 'kind', 'version'],
    },
    supportedSyncModes: ['full_refresh'],
  });
  const source = new Messages(stream);
  source.messages = rows(stream, [
    { id: '1', kind: 'a', version: 1 },
    { id: '1', kind: 'b', version: 1 },
  ]);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const dedup = (primaryKey: string[]) =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('items'), {
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite_dedup',
              cursorField: 'version',
              primaryKey,
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  const indexes = async () =>
    (
      await sql`SELECT indexdef FROM pg_indexes WHERE schemaname = '_warehouse' AND tablename = 'raw_items' AND indexname LIKE '\_elt\_dedup\_%'`
    ).map((row) => String(row.indexdef).replace(/^.* USING btree /, ''));

  await dedup(['id', 'kind']);
  assert.deepEqual(await indexes(), ['(id, kind)']);
  await dedup(['id']);
  assert.deepEqual(await indexes(), ['(id)']);

  // A table typed by hand, which no operation makes, stands in for one an
  // earlier stream shape left. The overwrite replaces its rows anyway, so it
  // loads a new table in its place.
  await sql`DROP TABLE _warehouse.raw_items CASCADE`;
  await sql`CREATE TABLE _warehouse.raw_items (id bigint, kind text, version bigint, loaded_at timestamptz NOT NULL)`;
  const oid = async () =>
    (
      await sql<
        { oid: number }[]
      >`SELECT '_warehouse.raw_items'::regclass::oid AS oid`
    )[0]?.oid;
  const stored = await oid();
  await dedup(['id']);
  assert.notEqual(await oid(), stored);
  assert.deepEqual(
    await sql<
      { data_type: string }[]
    >`SELECT data_type FROM information_schema.columns WHERE table_schema = '_warehouse' AND table_name = 'raw_items' AND column_name = 'id'`.then(
      (columns) => columns.map((column) => column.data_type),
    ),
    ['text'],
  );
  assert.deepEqual(await indexes(), ['(id)']);
});

test('a stored column that is NOT NULL where the stream allows null is relaxed in place, so a null value loads beside the kept rows', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        note: { type: ['string', 'null'], description: 'The note field.' },
      },
      required: ['id', 'note'],
    },
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  const source = new Messages(stream);
  source.messages = rows(stream, [{ id: 'b', note: null }]);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  // A table typed by hand, which no operation makes, stands in for one an
  // earlier stream shape left, when note could not be null.
  await sql`CREATE TABLE _warehouse.raw_items (id text, note text NOT NULL, loaded_at timestamptz NOT NULL, committed_in integer NOT NULL, _elt_row_hash text)`;
  await sql`INSERT INTO _warehouse.raw_items (id, note, loaded_at, committed_in) VALUES ('a', 'kept', now(), 0)`;
  const oid = async () =>
    (
      await sql<
        { oid: number }[]
      >`SELECT '_warehouse.raw_items'::regclass::oid AS oid`
    )[0]?.oid;
  const stored = await oid();

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, destination.table('items'), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.equal(await oid(), stored);
  assert.deepEqual(
    (await sql`SELECT id, note FROM marts.items ORDER BY id`).map((row) => ({
      ...row,
    })),
    [
      { id: 'a', note: 'kept' },
      { id: 'b', note: null },
    ],
  );
});

test('an explicit primary key a target gains or drops after a reset is added to or removed from the stored table in place, keeping its rows', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        title: { type: 'string', description: 'Note title.' },
      },
      required: ['id', 'title'],
    },
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
  });
  const source = new Messages(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipelineOf = (keyed: boolean) =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(
              stream,
              destination.table('items', (c) => [
                keyed ? c.text('id').primaryKey() : c.text('id'),
                c.text('title'),
              ]),
              {
                id: 'items',
                syncMode: 'incremental',
                destinationSyncMode: 'append',
              },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  const run = (keyed: boolean, data: readonly object[]) => {
    source.messages = rows(stream, data);
    return pipelineOf(keyed).run();
  };
  const key = async () =>
    (
      await sql<
        { attname: string }[]
      >`SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) WHERE i.indrelid = '_warehouse.raw_items'::regclass AND i.indisprimary`
    ).map(({ attname }) => attname);
  const oid = async () =>
    (
      await sql<
        { oid: number }[]
      >`SELECT '_warehouse.raw_items'::regclass::oid AS oid`
    )[0]?.oid;
  await run(false, [{ id: 'a', title: 'A' }]);
  const stored = await oid();

  // A changed column declaration changes the copy, so each change follows a
  // reset, which keeps the rows.
  await pipelineOf(true).reset();
  await run(true, [{ id: 'b', title: 'B' }]);
  const gained = await key();
  await pipelineOf(false).reset();
  // Only a table without the key takes b twice.
  await run(false, [{ id: 'b', title: 'B again' }]);

  assert.deepEqual(gained, ['id']);
  assert.deepEqual(await key(), []);
  assert.equal(await oid(), stored);
  assert.deepEqual(
    (await sql`SELECT id, title FROM marts.items ORDER BY id, title`).map(
      (row) => ({ ...row }),
    ),
    [
      { id: 'a', title: 'A' },
      { id: 'b', title: 'B' },
      { id: 'b', title: 'B again' },
    ],
  );
});

test('declarations are checked before any connection', () => {
  const url = 'postgres://u:p@127.0.0.1:1/db';
  assert.throws(
    () => new PostgresDestination({ url: 'mysql://x/y' }),
    /postgres:\/\/ connection URL/,
  );
  const destination = new PostgresDestination({ url });
  const sha8 = (name: string) => hash('sha256', name).slice(0, 8);
  // A table name sanitizing changes keeps a hash of the name asked for; one
  // past 63 bytes keeps its first 54 bytes and a hash.
  assert.equal(
    destination.table('_ELT_writers').name,
    `ELT_writers_${sha8('_ELT_writers')}`,
  );
  assert.equal(
    destination.table('x'.repeat(64)).name,
    `${'x'.repeat(54)}_${sha8('x'.repeat(64))}`,
  );
  assert.deepEqual(
    destination
      .table('items', (columns) => [columns.text('loaded_at')])
      .columns.map(({ name }) => name),
    ['loaded_at_1'],
  );
  assert.throws(
    () =>
      destination.table('items', (columns) => [
        columns.text('a'),
        columns.text('a'),
      ]),
    /Two columns hold one field/,
  );
  assert.doesNotMatch(JSON.stringify(destination), /u:p/);
});

test('an explicit column naming a field the stream does not declare fails before any connection', async () => {
  await using database = await databases.database();
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        'Order Id': { type: 'string', description: 'The Order Id field.' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: 'postgres://u:p@127.0.0.1:1/db',
  });

  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source: new ScriptedSource([stream], {}),
          destination,
          steps: [
            new Copy(
              stream,
              // Order Id is declared and stored as Order_Id; Missing Field is not.
              destination.table('items', (c) => [
                c.text('id'),
                c.text('Order Id'),
                c.text('Missing Field'),
              ]),
              {
                id: 'items',
                syncMode: 'full_refresh',
                destinationSyncMode: 'overwrite',
              },
            ),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    /Stream items does not describe field Missing Field/,
  );
});

test('a reader view over an undescribed field it renamed names the field, before any connection', async () => {
  await using database = await databases.database();
  const stream = new Stream({
    name: 'odd',
    jsonSchema: {
      type: 'object',
      description: 'One row per odd record.',
      properties: {
        id: { type: 'string', description: 'Id.' },
        'Order Items': { type: 'string' },
      },
      required: ['id', 'Order Items'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: 'postgres://u:p@127.0.0.1:1/db',
  });

  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source: new ScriptedSource([stream], {}),
          destination,
          steps: [
            new Copy(stream, destination.table('odd'), {
              id: 'odd',
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    /needs JSON Schema descriptions for Order Items of stream odd/,
  );
});

// One copy's checkpoint binding, as a run of that copy alone passes it.

test('a checkpoint that fails inside its commit leaves neither its rows nor its checkpoint, and the next run replays them once into an append target', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'integer', description: 'Record id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  // The checkpoint store's commit fails after the stage merged its rows. The
  // read makes the trigger because the run's claim, before it, provisions the
  // store's tables, which drops each trigger that the store did not declare.
  class Refusing extends Messages {
    protected override async *extract(configuration: CopyConfiguration) {
      await sql.unsafe(`
        CREATE FUNCTION _warehouse.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'disk full'; END $$;
        CREATE TRIGGER refuse BEFORE UPDATE OF position ON _warehouse.zukhruf_checkpoints FOR EACH ROW EXECUTE FUNCTION _warehouse.refuse();
      `);
      yield* super.extract(configuration);
    }
  }
  const source = new Messages(stream);
  const refusing = new Refusing(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = (source: Messages) =>
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('items'), {
              id: 'items',
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  const state = async () =>
    (
      await sql<
        { state: string }[]
      >`SELECT (position::json -> 'state')::text AS state FROM _warehouse.zukhruf_checkpoints`
    ).map((row) => row.state);
  source.messages = rows(stream, [{ id: 1 }]);
  await pipeline(source).run();
  const saved = await state();
  refusing.messages = rows(stream, [{ id: 2 }, { id: 3 }]);

  const failure = await pipeline(refusing)
    .run()
    .then(
      () => assert.fail('run should report the failed commit'),
      (error: unknown) => error,
    );
  const refused = {
    rows: (
      await sql<{ id: string }[]>`SELECT id FROM marts.items ORDER BY id`
    ).map((row) => row.id),
    state: await state(),
  };
  await sql.unsafe('DROP TRIGGER refuse ON _warehouse.zukhruf_checkpoints');
  source.messages = refusing.messages;
  await pipeline(source).run();

  assert.ok(failure instanceof PipelineError, String(failure));
  assert.equal(failure.results[0]?.count, 0);
  assert.match(String(failure.cause), /disk full/);
  assert.deepEqual(refused, { rows: ['1'], state: saved });
  assert.deepEqual(
    (await sql<{ id: string }[]>`SELECT id FROM marts.items ORDER BY id`).map(
      (row) => row.id,
    ),
    ['1', '2', '3'],
  );
});

test('a copy commits at each checkpoint, its rows share one loaded_at, and no checkpoint transaction idles meanwhile', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'integer', description: 'Record id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  const held = new Latch();
  const release = new Latch();
  class Paused extends Messages {
    protected override async *extract() {
      yield { stream: 'items', data: { id: 1 } };
      yield { type: 'STATE' as const, stream: 'items', state: { page: 1 } };
      held.open();
      await release.wait();
      yield { stream: 'items', data: { id: 2 } };
      yield { type: 'STATE' as const, stream: 'items', state: { page: 2 } };
    }
  }
  const source = new Paused(stream);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const running = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, destination.table('items'), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  await held.wait();
  // The first checkpoint's rows and state are already visible mid-load.
  const midway = {
    rows: (await sql<{ id: string }[]>`SELECT id FROM marts.items`).map(
      (row) => row.id,
    ),
    state: (
      await sql<
        { state: string }[]
      >`SELECT (position::json -> 'state')::text AS state FROM _warehouse.zukhruf_checkpoints`
    ).map((row) => row.state),
    checkpoints: (
      await sql<
        { state: string }[]
      >`SELECT state FROM pg_stat_activity WHERE application_name = 'elt-checkpoints' AND datname = current_database()`
    ).map((row) => row.state),
  };
  release.open();
  await running;

  assert.deepEqual(midway, {
    rows: ['1'],
    state: ['{"page":1}'],
    checkpoints: [],
  });
  assert.deepEqual(
    (
      await sql`SELECT count(DISTINCT loaded_at)::int AS n, count(*)::int AS rows FROM marts.items`
    ).map((row) => ({ ...row })),
    [{ n: 1, rows: 2 }],
  );
});

// Resolves once count sessions of the database wait for a lock, or once run
// ended.
async function waitingSessions(
  sql: postgres.Sql,
  count: number,
  run: Promise<unknown>,
  signal: AbortSignal,
): Promise<void> {
  let ended = false;
  const settled = run.finally(() => {
    ended = true;
  });
  const blocked = async () => {
    if (ended) return;
    const [row] = await sql<{ n: number }[]>`
      SELECT count(*)::int AS n FROM pg_stat_activity
      WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0`;
    assert.equal(row?.n, count);
  };
  await Promise.race([waitFor(blocked, { signal }), settled]);
}

void test.each(['a load', 'a clear'] as const, (second) =>
  test(`${second} of a full refresh copy that comes while its first commit is open waits for that commit, and then leaves no row of it`, async (t) => {
    await using database = await databases.database();
    await using clients = new AsyncDisposableStack();
    const sql = clients.adopt(
      postgres(database.connectionString, { max: 2, onnotice: () => {} }),
      (sql) => sql.end(),
    );
    const stream = new Stream({
      name: 'notes',
      jsonSchema: {
        type: 'object',
        description: 'A note.',
        properties: { id: { type: 'string', description: 'Id of the note.' } },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh'],
    });
    const destination = new PostgresDestination({
      url: database.connectionString,
    });
    // Two connections that load one copy, which no checkpoint fences.
    const copying = (name: string) => {
      const source = new Messages(stream, name);
      source.messages = rows(stream, [{ id: name }]);
      return new Pipeline({
        clock: globalThis,
        history: new PostgresSyncHistory({ url: database.connectionString }),
        connections: [
          new Connection({
            name,
            source,
            destination,
            steps: [
              new Copy(stream, destination.table('notes'), {
                id: 'notes',
                syncMode: 'full_refresh',
                destinationSyncMode: 'overwrite',
              }),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      });
    };
    await copying('first').run();
    // The first commit of left stops at its first row (platform setup that no
    // operation of the destination gives).
    await sql.unsafe(
      `CREATE FUNCTION public.gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(1); RETURN NULL; END $$;
       CREATE TRIGGER gate AFTER INSERT ON _warehouse.raw_notes FOR EACH ROW EXECUTE FUNCTION public.gate()`,
    );
    const gate = await sql.reserve();
    await gate`SELECT pg_advisory_lock(1)`;
    const left = copying('left').run();
    let right: Promise<unknown> | undefined;
    try {
      await waitingSessions(sql, 1, left, t.signal);
      right =
        second === 'a load' ? copying('right').run() : copying('right').clear();
      await waitingSessions(sql, 2, right, t.signal);
    } finally {
      await gate`SELECT pg_advisory_unlock(1)`;
      gate.release();
      await Promise.all([left, right]);
    }

    assert.deepEqual(
      [...(await sql`SELECT id FROM marts.notes`)],
      second === 'a load' ? [{ id: 'right' }] : [],
    );
  }),
);

test('a load and a clear do not wait for the open first commit of another target', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: { id: { type: 'string', description: 'Id of the note.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const copying = (table: string, id: string) => {
    const source = new Messages(stream, table);
    source.messages = rows(stream, [{ id }]);
    return new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: table,
          source,
          destination,
          steps: [
            new Copy(stream, destination.table(table), {
              id: table,
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  };
  for (const table of ['held', 'loaded', 'cleared'])
    await copying(table, 'old').run();
  // The first commit of held stops at its first row (platform setup that no
  // operation of the destination gives).
  await sql.unsafe(
    `CREATE FUNCTION public.gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(1); RETURN NULL; END $$;
     CREATE TRIGGER gate AFTER INSERT ON _warehouse.raw_held FOR EACH ROW EXECUTE FUNCTION public.gate()`,
  );
  const gate = await sql.reserve();
  await gate`SELECT pg_advisory_lock(1)`;
  const holding = copying('held', 'new').run();
  let whileHeld;
  try {
    await waitingSessions(sql, 1, holding, t.signal);
    await copying('loaded', 'new').run();
    await copying('cleared', 'new').clear();
    whileHeld = await sql`
      SELECT 'held' AS "table", id FROM marts.held
      UNION ALL SELECT 'loaded', id FROM marts.loaded
      UNION ALL SELECT 'cleared', id FROM marts.cleared`;
  } finally {
    await gate`SELECT pg_advisory_unlock(1)`;
    gate.release();
    await holding;
  }

  assert.deepEqual(
    [...whileHeld],
    [
      { table: 'held', id: 'old' },
      { table: 'loaded', id: 'new' },
    ],
  );
});

test('a clear that comes while a completed reload replaces the target waits for that commit, and then leaves no row of it', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  // A full refresh whose stream has the fields, so a field more reloads it.
  const copying = (...fields: string[]) => {
    const stream = new Stream({
      name: 'notes',
      jsonSchema: {
        type: 'object',
        description: 'A note.',
        properties: Object.fromEntries(
          fields.map((field) => [
            field,
            { type: 'string', description: `The ${field} of the note.` },
          ]),
        ),
        required: fields,
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh'],
    });
    const source = new Messages(stream);
    source.messages = rows(stream, [
      Object.fromEntries(fields.map((field) => [field, field])),
    ]);
    return new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('notes'), {
              id: 'notes',
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  };
  await copying('id').run();
  // The commit that completes the reload stops once it holds the hidden target
  // and before it replaces the target, when the history keeps the old row
  // (platform setup that no operation of the destination gives).
  const [history] = await sql<{ name: string }[]>`
    SELECT tablename AS name FROM pg_tables
    WHERE schemaname = '_warehouse' AND starts_with(tablename, '_elt_history_')`;
  assert.ok(history);
  await sql.unsafe(
    `CREATE FUNCTION public.gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(1); RETURN NULL; END $$;
     CREATE TRIGGER gate AFTER INSERT ON _warehouse."${history.name}" FOR EACH ROW EXECUTE FUNCTION public.gate()`,
  );
  const gate = await sql.reserve();
  await gate`SELECT pg_advisory_lock(1)`;
  const reloading = copying('id', 'title').run();
  let clearing: Promise<unknown> | undefined;
  try {
    await waitingSessions(sql, 1, reloading, t.signal);
    clearing = copying('id', 'title').clear();
    await waitingSessions(sql, 2, clearing, t.signal);
  } finally {
    await gate`SELECT pg_advisory_unlock(1)`;
    gate.release();
    await Promise.all([reloading, clearing]);
  }

  assert.deepEqual([...(await sql`SELECT id, title FROM marts.notes`)], []);
});

test('a clear of a table with no owner leaves the rows and the owner of a copy whose first commit comes while the clear runs', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: { id: { type: 'string', description: 'Id of the note.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const copying = (id: string) => {
    const source = new Messages(stream, id);
    source.messages = rows(stream, [{ id }]);
    return new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: id,
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('notes'), {
              id,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  };
  const first = copying('first');
  await first.run();
  await first.clear();
  // The next clear of first stops at a gate after it read the owner and before
  // it deletes the rows, when it records its load (platform setup that no
  // operation of the destination gives).
  await sql.unsafe(
    `CREATE FUNCTION public.gate() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(1); RETURN NULL; END $$;
     CREATE TRIGGER gate AFTER INSERT ON _warehouse."_elt_loads" FOR EACH ROW WHEN (NEW.connector = 'first') EXECUTE FUNCTION public.gate()`,
  );
  const gate = await sql.reserve();
  await gate`SELECT pg_advisory_lock(1)`;
  const clearing = first.clear();
  let loading;
  try {
    await waitingSessions(sql, 1, clearing, t.signal);
    loading = copying('second').run();
    await waitingSessions(sql, 2, loading, t.signal);
  } finally {
    await gate`SELECT pg_advisory_unlock(1)`;
    gate.release();
    await Promise.all([clearing, loading]);
  }

  assert.deepEqual(
    [...(await sql`SELECT id FROM marts.notes`)],
    [{ id: 'second' }],
  );
  assert.deepEqual(
    [...(await sql`SELECT target, writer FROM _warehouse._elt_writers`)],
    [{ target: 'raw_notes', writer: '{"copy":"second"}' }],
  );
});

test('clear empties a table and keeps views on it, releasing its owner and checkpoint; a table dropped by hand reloads from no checkpoint', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'integer', description: 'Record id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
  });
  const received: unknown[] = [];
  class Recording extends Messages {
    protected override async *extract(
      configuration: CopyConfiguration,
      state?: unknown,
    ) {
      received.push(state);
      yield* super.extract(configuration);
    }
  }
  const source = new Recording(stream);
  source.messages = rows(stream, [{ id: 1 }]);
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(stream, destination.table('items'), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const control = async () => ({
    rows: (
      await sql<{ n: number }[]>`SELECT count(*)::int AS n FROM marts.items`
    ).map((row) => row.n),
    owners: (
      await sql<
        { target: string }[]
      >`SELECT target FROM _warehouse._elt_writers`
    ).map((row) => row.target),
    checkpoints: (
      await sql<
        { id: string }[]
      >`SELECT stream::json ->> 'copy' AS id FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL`
    ).map((row) => row.id),
  });
  await pipeline.run();
  await sql`CREATE VIEW public.items_view AS SELECT id FROM marts.items`;

  await pipeline.clear();
  assert.deepEqual(await control(), { rows: [0], owners: [], checkpoints: [] });
  await pipeline.run();
  assert.deepEqual(await control(), {
    rows: [1],
    owners: ['raw_items'],
    checkpoints: ['items'],
  });
  assert.deepEqual(
    (await sql<{ id: string }[]>`SELECT id FROM public.items_view`).map(
      (row) => row.id,
    ),
    ['1'],
  );

  await sql`DROP VIEW public.items_view`;
  await sql`DROP TABLE _warehouse.raw_items CASCADE`;
  received.length = 0;
  await pipeline.run();

  assert.deepEqual(received, [null]);
  assert.deepEqual(await control(), {
    rows: [1],
    owners: ['raw_items'],
    checkpoints: ['items'],
  });
});

// A stream of { id, version } rows keyed by id, deletable.
const scripted = (name: string, { snapshot = true } = {}) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'integer', description: 'Record version.' },
      },
      required: ['id', 'version'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: snapshot ? true : undefined,
    emitsDeletes: true,
  });

// One entry of a script: a message to emit, an Error to throw there, or a
// step to run (and await) once the consumer took the entry before it.
type Scripted = SourceMessage | Error | (() => unknown);

// Reads what a test scripts for each stream, up to concurrency streams at once.
class ScriptedSource extends LiveSource {
  override coverage() {
    return { description: 'test', selection: {} };
  }

  readonly identity = 'scripted';
  protected readonly catalog: Catalog;
  protected override readonly concurrency: number;
  scripts: Record<string, readonly Scripted[]>;

  constructor(
    streams: readonly Stream[],
    scripts: Record<string, readonly Scripted[]>,
    { concurrency = 1 } = {},
  ) {
    super();
    this.catalog = new Catalog(streams);
    this.scripts = scripts;
    this.concurrency = concurrency;
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]) {
    return filled(streams);
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    _partition: Partition | null,
    _context: AsyncDisposableStack,
    _signal: AbortSignal | undefined,
    _states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    yield* this.play(configuration.stream.name);
  }

  protected async *play(script: string) {
    for (const entry of this.scripts[script] ?? []) {
      if (Error.isError(entry)) throw entry;
      if (typeof entry === 'function') await entry();
      else yield entry;
    }
  }
}

const record = (stream: string, id: string, version: number) => ({
  stream,
  data: { id, version },
});
const checkpoint = (stream: string, state: unknown) => ({
  type: 'STATE' as const,
  stream,
  state,
});
// A deletion of a cursor_newer copy carries its cursor; one of a replace
// copy carries none.
const removal = (stream: string, id: string, cursor?: number) => ({
  type: 'DELETE' as const,
  stream,
  key: { id },
  ...(cursor === undefined ? {} : { cursor }),
});
// More records than one flush holds, so some already sit in the stage table.
const flushed = (stream: string, prefix: string) =>
  Array.from({ length: 1500 }, (_, index) =>
    record(stream, `${prefix}${index}`, 1),
  );

const incremental = (id: string) =>
  ({
    id,
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
  }) as const;

const loaded = async (sql: postgres.Sql, table: string) =>
  (
    await sql.unsafe<{ id: string; version: number }[]>(
      `SELECT id, version::int FROM marts.${table} ORDER BY id COLLATE "C"`,
    )
  ).map(({ id, version }) => `${id}:${version}`);

const savedStates = async (sql: postgres.Sql) =>
  (
    await sql<
      { id: string; state: string }[]
    >`SELECT stream::json ->> 'copy' AS id, (position::json -> 'state')::text AS state FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL ORDER BY id`
  ).map(({ id, state }) => `${id}=${state}`);

test('a stream that fails publishes none of its staged rows while its sibling commits, and a failing overwrite keeps the old table', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const broken = scripted('broken');
  const good = scripted('good');
  const snapshot = scripted('snapshot');
  const source = new ScriptedSource([broken, good, snapshot], {
    snapshot: [record('snapshot', 'old', 1)],
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(broken, destination.table('broken'), incremental('broken')),
          new Copy(good, destination.table('good'), incremental('good')),
          new Copy(snapshot, destination.table('snapshot')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await pipeline.run();

  source.scripts = {
    broken: [...flushed('broken', 'b'), new Error('broken upstream')],
    good: [record('good', 'g1', 1), checkpoint('good', { page: 1 })],
    snapshot: [...flushed('snapshot', 'new'), new Error('snapshot upstream')],
  };
  const error = await pipeline.run().then(
    () => assert.fail('the broken streams should fail the run'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.length,
    ]),
    [
      ['broken', 0, 1],
      ['good', 1, 0],
      ['snapshot', 0, 1],
    ],
  );
  assert.deepEqual(await loaded(sql, 'broken'), []);
  assert.deepEqual(await loaded(sql, 'good'), ['g1:1']);
  assert.deepEqual(await loaded(sql, 'snapshot'), ['old:1']);
  assert.deepEqual(await savedStates(sql), ['good={"page":1}']);
});

test("a failing partition's flushed rows are discarded while the next partition commits", async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const pages = new Stream({
    name: 'pages',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        site: { type: 'string', description: 'The site field.' },
        id: { type: 'string', description: 'Record id.' },
        version: { type: 'integer', description: 'Record version.' },
      },
      required: ['site', 'id', 'version'],
    },
    primaryKey: ['site', 'id'],
    partitionKey: ['site'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  class Sites extends ScriptedSource {
    override coverage() {
      return {
        description: 'Configured properties a and b.',
        selection: { sites: ['a', 'b'] },
      };
    }
    protected override partitions() {
      return [{ site: 'a' }, { site: 'b' }];
    }
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      partition: Partition | null,
    ) {
      yield* this.play(
        `${configuration.stream.name}/${String(partition?.site)}`,
      );
    }
  }
  const page = (site: string, id: string) => ({
    stream: 'pages',
    data: { site, id, version: 1 },
  });
  const source = new Sites([pages], {
    'pages/a': [
      ...Array.from({ length: 1500 }, (_, index) => page('a', String(index))),
      new Error('scan of a broke'),
    ],
    'pages/b': [page('b', '1'), checkpoint('pages', { page: 1 })],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });

  const error = await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(pages, destination.table('pages'), {
            id: 'pages',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  })
    .run()
    .then(
      () => assert.fail('partition a should fail the run'),
      (error: unknown) => error,
    );

  assert.ok(error instanceof PipelineError, String(error));
  const [result] = error.results;
  assert.equal(result?.count, 1);
  assert.deepEqual(
    result.failures.map(({ partition }) => partition),
    [{ site: 'a' }],
  );
  assert.deepEqual(
    (
      await sql<
        { site: string; id: string }[]
      >`SELECT site, id FROM marts.pages`
    ).map(({ site, id }) => `${site}/${id}`),
    ['b/1'],
  );
  assert.deepEqual(await savedStates(sql), ['pages={"page":1}']);
});

test('a staged unit merges like its operations applied one at a time, under replace and cursor_newer', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const script = (stream: string, versioned: boolean) => [
    record(stream, 'a', 1),
    removal(stream, 'a', versioned ? 1 : undefined),
    record(stream, 'a', 2),
    record(stream, 'b', 1),
    removal(stream, 'b', versioned ? 2 : undefined),
    record(stream, 'c', 5),
    record(stream, 'c', 3),
    record(stream, 'd', 4),
    record(stream, 'd', 4),
    checkpoint(stream, { page: 1 }),
  ];
  const replacing = scripted('replacing');
  // cursor_newer needs a cursor the copy selects, not a source-defined one.
  const guarded = scripted('guarded', { snapshot: false });
  const source = new ScriptedSource([replacing, guarded], {
    replacing: script('replacing', false),
    guarded: script('guarded', true),
  });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(
            replacing,
            destination.table('replacing'),
            incremental('replacing'),
          ),
          new Copy(guarded, destination.table('guarded'), {
            ...incremental('guarded'),
            cursorField: 'version',
            dedupPolicy: 'cursor_newer',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  // replace applies the operations in source order: a is deleted then
  // reloaded at 2, b ends deleted, and each key keeps its last record.
  // cursor_newer ranks a key's records and deletions by cursor, the first on
  // ties: a@2 beats the deletion at 1, which ties a@1; the deletion at 2
  // beats b@1; c keeps its greatest cursor.
  assert.deepEqual(await loaded(sql, 'replacing'), ['a:2', 'c:3', 'd:4']);
  assert.deepEqual(await loaded(sql, 'guarded'), ['a:2', 'c:5', 'd:4']);
});

test('every field name is sanitized as Airbyte does, around the names Postgres keeps for itself, and each value lands under its column, whose comment names the source field', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  // A name past 63 bytes keeps its first 54, then `_` and the first 8 hex
  // digits of the SHA-256 of the field name.
  const fitted = (field: string) =>
    `${field.slice(0, 54)}_${hash('sha256', field).slice(0, 8)}`;
  const long = 'x'.repeat(100);
  const sharing = `${'x'.repeat(60)}${'y'.repeat(10)}`;
  // Each field, in field order, and the column the documented rule gives it.
  const names: (readonly [string, string])[] = [
    ['id', 'id'],
    ['Order Items', 'Order_Items'],
    // Airbyte's own function gives Foo_Bar, _1foo and special for these.
    ['Foo.Bar', 'Foo_Bar'],
    ['c  d', 'c_d'],
    ['e\tf', 'e_f'],
    ['x-y', 'x_y'],
    ['0th', '_0th'],
    ['Foo', 'Foo'],
    ['foo', 'foo'],
    ['spécial', 'special'],
    ['名前', '__'],
    ['氏名', '___1'],
    ['1st', '_1st'],
    ['a b', 'a_b'],
    ['a_b', 'a_b_1'],
    ['a_b_1', 'a_b_1_1'],
    ['loaded_at', 'loaded_at_1'],
    ['committed_in', 'committed_in_1'],
    ['replaced_in', 'replaced_in_1'],
    ['_elt_row_hash', 'elt_row_hash'],
    ['_elt_seq', 'elt_seq'],
    ['_elt_op', 'elt_op'],
    ['_elt_rank', 'elt_rank'],
    ['_ELT_seq', 'ELT_seq'],
    ['xmin', 'xmin_1'],
    ['xmax', 'xmax_1'],
    ['cmin', 'cmin_1'],
    ['cmax', 'cmax_1'],
    ['ctid', 'ctid_1'],
    ['tableoid', 'tableoid_1'],
    ['', '_'],
    // A field already holding the name a long field fits to sends that long
    // field on to its `_1`.
    [fitted(long), fitted(long)],
    [long, fitted(`${long}_1`)],
    [sharing, fitted(sharing)],
  ];
  const odd = new Stream({
    name: 'odd',
    jsonSchema: {
      type: 'object',
      description: 'One row per odd record.',
      properties: Object.fromEntries(
        names.map(([field], index) => [
          field,
          { type: 'string', description: `Field ${index}.` },
        ]),
      ),
      required: names.map(([field]) => field),
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const source = new ScriptedSource([odd], {
    odd: [
      {
        stream: 'odd',
        data: Object.fromEntries(
          names.map(([field], index) => [field, `v${index}`]),
        ),
      },
    ],
  });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(odd, destination.table('odd'), {
            id: 'odd',
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  const described = async (relation: string) => [
    ...(await sql<
      { name: string; description: string | null }[]
    >`SELECT a.attname AS name, col_description(a.attrelid, a.attnum) AS description
      FROM pg_attribute a WHERE a.attrelid = ${relation}::regclass AND a.attnum > 0 ORDER BY a.attnum`),
  ];
  const view = await described('marts.odd');
  assert.deepEqual(
    view.map(({ name }) => name),
    [...names.map(([, column]) => column), 'loaded_at'],
  );
  assert.deepEqual(
    view.slice(0, -1).map(({ description }) => description),
    names.map(([field, column], index) =>
      field === column
        ? `Field ${index}.`
        : `Field ${index}. Source field: ${JSON.stringify(field)}.`,
    ),
  );
  assert.match(String(view.at(-1)?.description), /^Start time of the load/);
  assert.deepEqual(await described('_warehouse.raw_odd'), [
    ...view,
    {
      name: 'committed_in',
      description:
        'Number of the commit that last wrote this row: the row of _warehouse._elt_commits with this number tells when, and in which load.',
    },
    { name: '_elt_row_hash', description: null },
  ]);
  const [row] = await sql.unsafe<Record<string, unknown>[]>(
    `SELECT ${names.map(([, column]) => `"${column}"`).join(', ')} FROM marts.odd`,
  );
  assert.deepEqual(
    names.map(([, column]) => row?.[column]),
    names.map((_, index) => `v${index}`),
  );
});

test('a key named last merges like its operations applied one at a time', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const keyed = (name: string, snapshot: boolean) =>
    new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description: 'A test record.',
        properties: {
          last: { type: 'string', description: 'The last field.' },
          version: { type: 'integer', description: 'Record version.' },
        },
        required: ['last', 'version'],
      },
      primaryKey: ['last'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: snapshot ? true : undefined,
      emitsDeletes: true,
    });
  const script = (stream: string, versioned: boolean) => {
    const put = (last: string, version: number) => ({
      stream,
      data: { last, version },
    });
    const remove = (last: string, cursor: number) => ({
      type: 'DELETE' as const,
      stream,
      key: { last },
      ...(versioned ? { cursor } : {}),
    });
    return [
      put('a', 1),
      remove('a', 1),
      put('a', 2),
      put('b', 1),
      remove('b', 2),
      put('c', 5),
      put('c', 3),
      checkpoint(stream, { page: 1 }),
    ];
  };
  const replacing = keyed('replacing', true);
  const guarded = keyed('guarded', false);
  const source = new ScriptedSource([replacing, guarded], {
    replacing: script('replacing', false),
    guarded: script('guarded', true),
  });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(
            replacing,
            destination.table('replacing'),
            incremental('replacing'),
          ),
          new Copy(guarded, destination.table('guarded'), {
            ...incremental('guarded'),
            cursorField: 'version',
            dedupPolicy: 'cursor_newer',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  const rows = async (table: string) =>
    (
      await sql.unsafe<{ last: string; version: number }[]>(
        `SELECT "last", version::int FROM marts.${table} ORDER BY "last" COLLATE "C"`,
      )
    ).map(({ last, version }) => `${last}:${version}`);
  // replace: a is deleted, then loaded again at 2; b ends deleted.
  // cursor_newer: a@2 beats the deletion at 1, the deletion at 2 beats b@1.
  assert.deepEqual(await rows('replacing'), ['a:2', 'c:3']);
  assert.deepEqual(await rows('guarded'), ['a:2', 'c:5']);
});

test('renamed columns keep their table across runs, and a field added upstream is added to it in place under the same reader view', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const shaped = (fields: readonly string[]) =>
    new Stream({
      name: 'odd',
      jsonSchema: {
        type: 'object',
        description: 'One row per odd record.',
        properties: Object.fromEntries(
          fields.map((field) => [
            field,
            { type: 'string', description: `${field}.` },
          ]),
        ),
        required: [...fields],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
    });
  const before = ['id', 'Order Items', 'loaded_at', 'x'.repeat(70)];
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const run = (stream: Stream, script: readonly Scripted[]) =>
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source: new ScriptedSource([stream], { odd: script }),
          destination,
          steps: [
            new Copy(stream, destination.table('odd'), incremental('odd')),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run();
  const row = (fields: readonly string[], id: string) => ({
    stream: 'odd',
    data: Object.fromEntries(fields.map((field) => [field, `${id}:${field}`])),
  });
  const table = async () =>
    (
      await sql<
        { oid: number }[]
      >`SELECT '_warehouse.raw_odd'::regclass::oid AS oid`
    )[0]?.oid;
  const viewOid = async () =>
    (await sql<{ oid: number }[]>`SELECT 'marts.odd'::regclass::oid AS oid`)[0]
      ?.oid;
  const view = async () => [
    ...(await sql.unsafe(`SELECT * FROM marts.odd ORDER BY id`)),
  ];

  await run(shaped(before), [row(before, 'a'), checkpoint('odd', { n: 1 })]);
  const first = await table();
  const firstView = await viewOid();
  const loaded = await view();
  await run(shaped(before), [checkpoint('odd', { n: 1 })]);

  // Nothing changed, so nothing was rebuilt or rewritten.
  assert.equal(await table(), first);
  assert.equal(await viewOid(), firstView);
  assert.deepEqual(await view(), loaded);

  const after = [...before, 'New Field'];
  await run(shaped(after), [row(after, 'a'), checkpoint('odd', { n: 2 })]);

  // The new field is added to the stored table in place, keeping its rows.
  assert.equal(await table(), first);
  const [reloaded] = await view();
  assert.equal(reloaded?.New_Field, 'a:New Field');
  assert.equal(reloaded.Order_Items, 'a:Order Items');
  assert.equal(reloaded.loaded_at_1, 'a:loaded_at');
});

test('a key and cursor past 63 bytes merge under their renamed columns, which the table comment names', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const part = 'k'.repeat(70);
  const cursor = 'c'.repeat(70);
  // A name past 63 bytes keeps its first 54, then `_` and the first 8 hex
  // digits of the SHA-256 of the field name.
  const column = (field: string) =>
    `${field.slice(0, 54)}_${hash('sha256', field).slice(0, 8)}`;
  const keyed = (name: string, snapshot: boolean) =>
    new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description: 'A test record.',
        properties: {
          last: { type: 'string', description: 'The last field.' },
          [part]: { type: 'string', description: 'The part of the key.' },
          [cursor]: { type: 'integer', description: 'The cursor.' },
        },
        required: ['last', part, cursor],
      },
      primaryKey: ['last', part],
      supportedSyncModes: ['full_refresh', 'incremental'],
      sourceDefinedCursor: snapshot ? true : undefined,
      emitsDeletes: true,
    });
  const script = (stream: string, versioned: boolean) => {
    const put = (last: string, version: number) => ({
      stream,
      data: { last, [part]: 'p', [cursor]: version },
    });
    const remove = (last: string, cursor: number) => ({
      type: 'DELETE' as const,
      stream,
      key: { last, [part]: 'p' },
      ...(versioned ? { cursor } : {}),
    });
    return [
      put('a', 1),
      remove('a', 1),
      put('a', 2),
      put('b', 1),
      remove('b', 2),
      put('c', 5),
      put('c', 3),
      checkpoint(stream, { page: 1 }),
    ];
  };
  const replacing = keyed('replacing', true);
  const guarded = keyed('guarded', false);
  const source = new ScriptedSource([replacing, guarded], {
    replacing: script('replacing', false),
    guarded: script('guarded', true),
  });

  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(
            replacing,
            destination.table('replacing'),
            incremental('replacing'),
          ),
          new Copy(guarded, destination.table('guarded'), {
            ...incremental('guarded'),
            cursorField: cursor,
            dedupPolicy: 'cursor_newer',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await pipeline.run();

  const rows = async (table: string) =>
    (
      await sql.unsafe<{ last: string; part: string; version: number }[]>(
        `SELECT "last", "${column(part)}" AS part, "${column(cursor)}"::int AS version FROM marts.${table} ORDER BY "last" COLLATE "C"`,
      )
    ).map(({ last, part, version }) => `${last}:${part}:${version}`);
  // replace: a is deleted, then loaded again at 2; b ends deleted.
  // cursor_newer: a@2 beats the deletion at 1, the deletion at 2 beats b@1.
  assert.deepEqual(await rows('replacing'), ['a:p:2', 'c:p:3']);
  assert.deepEqual(await rows('guarded'), ['a:p:2', 'c:p:5']);
  const comment = async (table: string) =>
    String(
      (
        await sql`SELECT obj_description(${`marts.${table}`}::regclass) AS comment`
      )[0]?.comment,
    );
  assert.match(
    await comment('replacing'),
    new RegExp(`Copy key: last, ${column(part)}\\.`),
  );
  assert.match(
    await comment('guarded'),
    new RegExp(`the greatest ${column(cursor)} wins`),
  );

  // Against the rows the first run left: a deletion by the renamed key, and
  // a record older than the stored cursor.
  const later = (stream: string, versioned: boolean) => [
    {
      type: 'DELETE' as const,
      stream,
      key: { last: 'a', [part]: 'p' },
      ...(versioned ? { cursor: 3 } : {}),
    },
    { stream, data: { last: 'c', [part]: 'p', [cursor]: 4 } },
    checkpoint(stream, { page: 2 }),
  ];
  source.scripts = {
    replacing: later('replacing', false),
    guarded: later('guarded', true),
  };
  await pipeline.run();

  assert.deepEqual(await rows('replacing'), ['c:p:4']);
  assert.deepEqual(await rows('guarded'), ['c:p:5']);
});

test('a checkpoint lost between commit and save replays to the same rows', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const items = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        name: { type: 'string', description: 'Display name.' },
      },
      required: ['id', 'name'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  class Snapshots extends ScriptedSource {
    rows: Record<string, unknown>[] = [];
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: unknown,
      _context: unknown,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      yield* diffSnapshot(configuration, this.rows, states, {
        policy: new ClosedWorld(),
        signal: undefined,
      });
    }
  }
  const source = new Snapshots([items], {});
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(items, destination.table('items'), incremental('items')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const names = async () =>
    (
      await sql<
        { id: string; name: string }[]
      >`SELECT id, name FROM marts.items ORDER BY id`
    ).map(({ id, name }) => `${id}:${name}`);
  source.rows = [
    { id: 'a', name: 'A' },
    { id: 'b', name: 'B' },
    { id: 'c', name: 'C' },
  ];
  // The snapshot of the checkpoint, one row for each key of its map state.
  const snapshot = async () => [
    ...(await sql`SELECT key, value FROM _warehouse.zukhruf_checkpoint_states ORDER BY key`),
  ];
  await pipeline.run();
  const [first] = await sql<
    { position: string | null }[]
  >`SELECT position FROM _warehouse.zukhruf_checkpoints`;
  assert.ok(first);
  assert.notEqual(first.position, null);
  const firstStates =
    await sql`SELECT * FROM _warehouse.zukhruf_checkpoint_states`;
  source.rows = [
    { id: 'a', name: 'A' },
    { id: 'b', name: 'B2' },
    { id: 'd', name: 'D' },
  ];
  await pipeline.run();
  const settled = { rows: await names(), snapshot: await snapshot() };

  // The second run's rows committed but its checkpoint was never saved.
  await sql.begin(async (transaction) => {
    await transaction`UPDATE _warehouse.zukhruf_checkpoints SET position = ${first.position}`;
    await transaction`DELETE FROM _warehouse.zukhruf_checkpoint_states`;
    await transaction`INSERT INTO _warehouse.zukhruf_checkpoint_states ${transaction(firstStates)}`;
  });
  const [replay] = await pipeline.run();

  assert.deepEqual(settled.rows, ['a:A', 'b:B2', 'd:D']);
  assert.equal(settled.snapshot.length, 3);
  assert.deepEqual([replay?.count, replay?.deleted], [2, 1]);
  assert.deepEqual(
    { rows: await names(), snapshot: await snapshot() },
    settled,
  );
});

test('list fields load as one jsonb column each, their items in order, and an unchanged snapshot writes nothing', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const lists = new Stream({
    name: 'lists',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        counts: {
          type: 'array',
          description: 'Counts.',
          items: { type: 'integer' },
        },
        words: {
          type: ['array', 'null'],
          description: 'Words.',
          items: { type: 'string' },
        },
        ratios: {
          type: 'array',
          description: 'Ratios.',
          items: { type: 'number' },
        },
        flags: {
          type: 'array',
          description: 'Flags.',
          items: { type: 'boolean' },
        },
        days: {
          type: 'array',
          description: 'Days.',
          items: { type: 'string', format: 'date' },
        },
        times: {
          type: 'array',
          description: 'Instants.',
          items: { type: 'string', format: 'date-time' },
        },
      },
      required: ['id', 'counts', 'words', 'ratios', 'flags', 'days', 'times'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  class Snapshots extends ScriptedSource {
    rows: Record<string, unknown>[] = [];
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: unknown,
      _context: unknown,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      yield* diffSnapshot(configuration, this.rows, states, {
        policy: new ClosedWorld(),
        signal: undefined,
      });
    }
  }
  const source = new Snapshots([lists], {});
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(lists, destination.table('lists'), incremental('lists')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const a = {
    id: 'a',
    counts: [3, 1, 9007199254740991],
    words: ['b', 'a', 'b'],
    ratios: [0.5, -2],
    flags: [true, false],
    days: ['0000-03-01', '2024-02-29'],
    times: ['2025-01-02T03:04:05.006Z'],
  };
  const b = {
    id: 'b',
    counts: [],
    words: null,
    ratios: [],
    flags: [],
    days: [],
    times: [],
  };
  source.rows = [a, b];

  const [first] = await pipeline.run();
  const [unchanged] = await pipeline.run();
  source.rows = [{ ...a, counts: [3, 1] }, b];
  const [changed] = await pipeline.run();

  assert.deepEqual([first?.count, unchanged?.count, changed?.count], [2, 0, 1]);
  assert.deepEqual(
    (
      await sql`SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = '_warehouse' AND table_name = 'raw_lists' AND column_name NOT IN ('id', 'loaded_at', 'committed_in', '_elt_row_hash') ORDER BY ordinal_position`
    ).map((column) => ({ ...column })),
    ['counts', 'words', 'ratios', 'flags', 'days', 'times'].map((name) => ({
      column_name: name,
      data_type: 'jsonb',
      is_nullable: 'YES',
    })),
  );
  assert.deepEqual(
    (
      await sql`SELECT id,
        (SELECT sum(item::bigint)::int FROM jsonb_array_elements_text(counts) AS item) AS total,
        ARRAY(SELECT item::bigint::text FROM jsonb_array_elements_text(counts) WITH ORDINALITY AS i (item, n) ORDER BY n) AS counts,
        ARRAY(SELECT item FROM jsonb_array_elements_text(words) WITH ORDINALITY AS i (item, n) ORDER BY n) AS words,
        words ? 'a' AS has_a,
        ARRAY(SELECT item::float8 FROM jsonb_array_elements_text(ratios) WITH ORDINALITY AS i (item, n) ORDER BY n) AS ratios,
        ARRAY(SELECT item::boolean FROM jsonb_array_elements_text(flags) WITH ORDINALITY AS i (item, n) ORDER BY n) AS flags,
        days->>0 AS year_zero, (days->>1)::date::text AS leap_day,
        (times->>0)::timestamptz = TIMESTAMPTZ '2025-01-02T03:04:05.006Z' AS instant,
        jsonb_array_length(times) AS times
        FROM marts.lists ORDER BY id`
    ).map((row) => ({ ...row })),
    [
      {
        id: 'a',
        total: 4,
        counts: ['3', '1'],
        words: ['b', 'a', 'b'],
        has_a: true,
        ratios: [0.5, -2],
        flags: [true, false],
        // The text that was sent. The date input of Postgres takes no year
        // 0000, so no reader can cast this item to a date.
        year_zero: '0000-03-01',
        leap_day: '2024-02-29',
        instant: true,
        times: 1,
      },
      {
        id: 'b',
        total: null,
        counts: [],
        words: [],
        has_a: null,
        ratios: [],
        flags: [],
        year_zero: null,
        leap_day: null,
        instant: null,
        times: 0,
      },
    ],
  );
  // A list that is NULL gives the same rows above as an empty one.
  const kinds = {
    counts: 'array',
    words: 'array',
    ratios: 'array',
    flags: 'array',
    days: 'array',
    times: 'array',
  };
  assert.deepEqual(
    [
      ...(await sql`SELECT jsonb_typeof(counts) AS counts, jsonb_typeof(words) AS words, jsonb_typeof(ratios) AS ratios, jsonb_typeof(flags) AS flags, jsonb_typeof(days) AS days, jsonb_typeof(times) AS times FROM marts.lists ORDER BY id`),
    ],
    [kinds, { ...kinds, words: null }],
  );
});

test('a list of objects loads as one jsonb column, each object with its fields, in order', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  // A page's language copies, as it declares them.
  const pages = new Stream({
    name: 'pages',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        copies: {
          type: ['array', 'null'],
          description: 'The language copies of the page.',
          items: {
            type: 'object',
            properties: {
              language: { type: 'string', description: 'The language field.' },
              url: { type: 'string', description: 'The url field.' },
            },
            required: ['language', 'url'],
          },
        },
      },
      required: ['id', 'copies'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  class Snapshots extends ScriptedSource {
    rows: Record<string, unknown>[] = [];
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: unknown,
      _context: unknown,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      yield* diffSnapshot(configuration, this.rows, states, {
        policy: new ClosedWorld(),
        signal: undefined,
      });
    }
  }
  const source = new Snapshots([pages], {});
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  source.rows = [
    {
      id: 'a',
      copies: [
        { language: 'en', url: 'https://example.com/' },
        { language: 'de', url: 'https://example.com/de/' },
      ],
    },
    { id: 'b', copies: null },
  ];

  const [result] = await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(pages, destination.table('pages'), incremental('pages')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.equal(result?.count, 2);
  assert.deepEqual(
    (
      await sql<
        { data_type: string }[]
      >`SELECT data_type FROM information_schema.columns WHERE table_schema = '_warehouse' AND table_name = 'raw_pages' AND column_name = 'copies'`
    ).map(({ data_type }) => data_type),
    ['jsonb'],
  );
  assert.deepEqual(
    (
      await sql`SELECT id, (SELECT string_agg(copy->>'language' || ' ' || (copy->>'url'), ', ' ORDER BY position) FROM jsonb_array_elements(copies) WITH ORDINALITY AS item (copy, position)) AS copies FROM marts.pages ORDER BY id`
    ).map((row) => ({ ...row })),
    [
      {
        id: 'a',
        copies: 'en https://example.com/, de https://example.com/de/',
      },
      { id: 'b', copies: null },
    ],
  );
});

test('a list item whose field has another shape than its schema declares fails its copy', async () => {
  await using database = await databases.database();
  const pages = new Stream({
    name: 'pages',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        copies: {
          type: 'array',
          description: 'The language copies of the page.',
          items: {
            type: 'object',
            properties: {
              language: { type: 'string', description: 'The language field.' },
              url: { type: 'string', description: 'The url field.' },
            },
            required: ['language', 'url'],
          },
        },
      },
      required: ['id', 'copies'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  // A source that validates nothing, so the destination is the last check.
  class Snapshots extends ScriptedSource {
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: unknown,
      _context: unknown,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      yield* diffSnapshot(
        configuration,
        [
          {
            id: 'a',
            copies: [{ language: 'en', url: { href: 'https://example.com/' } }],
          },
        ],
        states,
        { policy: new ClosedWorld(), signal: undefined },
      );
    }
  }
  const source = new Snapshots([pages], {});
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url: database.connectionString }),
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(pages, destination.table('pages'), incremental('pages')),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    /Field "copies" requires struct\(language text, url text\)\[\] \(not null\)/,
  );
});

test('a list item of the wrong type fails its copy for each item type a stream declares, also when it is almost of that type', async () => {
  await using database = await databases.database();
  // Each item type, with an element that a looser check would take.
  const cases = [
    { items: { type: 'string' }, element: 1, spelling: 'text[]' },
    { items: { type: 'integer' }, element: 1.5, spelling: 'integer[]' },
    { items: { type: 'number' }, element: '1', spelling: 'real[]' },
    { items: { type: 'boolean' }, element: 1, spelling: 'boolean[]' },
    {
      items: { type: 'string', format: 'date' },
      element: '2026-02-30',
      spelling: 'date[]',
    },
    {
      items: { type: 'string', format: 'date-time' },
      element: '2026-11-02',
      spelling: 'date-time(3)[]',
    },
    {
      items: { type: 'string', format: 'int64' },
      element: '1.5',
      spelling: 'int64[]',
    },
    {
      items: { type: 'string', contentEncoding: 'base64' },
      element: 'AAE',
      spelling: 'base64[]',
    },
  ] as const;
  const streams = cases.map(
    ({ items }, index) =>
      new Stream({
        name: `case_${index}`,
        jsonSchema: {
          type: 'object',
          description: 'A test record.',
          properties: {
            id: { type: 'string', description: 'Record id.' },
            values: { type: 'array', description: 'Values.', items },
          },
          required: ['id', 'values'],
        },
        primaryKey: ['id'],
        supportedSyncModes: ['full_refresh', 'incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
      }),
  );
  // A source that validates nothing, so the destination is the last check.
  class Snapshots extends ScriptedSource {
    protected override async *extract(
      configuration: CopyConfiguration,
      _state: unknown,
      _partition: unknown,
      _context: unknown,
      _signal: AbortSignal | undefined,
      states: PartitionStates,
    ) {
      const { element } =
        cases[streams.indexOf(configuration.stream)] ?? assert.fail();
      yield* diffSnapshot(
        configuration,
        [{ id: 'a', values: [element] }],
        states,
        { policy: new ClosedWorld(), signal: undefined },
      );
    }
  }
  const source = new Snapshots(streams, {});
  const destination = new PostgresDestination({
    url: database.connectionString,
  });

  for (const [index, stream] of streams.entries())
    await assert.rejects(
      new Pipeline({
        clock: globalThis,
        history: new PostgresSyncHistory({ url: database.connectionString }),
        connections: [
          new Connection({
            name: 'test',
            source,
            destination,
            steps: [
              new Copy(
                stream,
                destination.table(stream.name),
                incremental(stream.name),
              ),
            ],
          }),
        ],
        admission: new SemaphoreSlim(1),
      }).run(),
      {
        message: `The following copies did not load completely: ${stream.name}: Field "values" requires ${String(cases[index]?.spelling)} (not null)`,
      },
    );
});

test("a statement that fails in one stream's merge does not erase a sibling's stage", async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const staged = scripted('staged');
  const dated = new Stream({
    name: 'dated',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        on: { type: 'string', format: 'date', description: 'The on field.' },
      },
      required: ['id', 'on'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  const source = new ScriptedSource(
    [staged, dated],
    {
      staged: [checkpoint('staged', { page: 0 })],
      dated: [
        { stream: 'dated', data: { id: 'a', on: '2026-01-01' } },
        checkpoint('dated', { page: 0 }),
      ],
    },
    { concurrency: 2 },
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(staged, destination.table('staged'), incremental('staged')),
          new Copy(dated, destination.table('dated'), incremental('dated')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await pipeline.run();
  // A constraint someone added to the table stays authoritative.
  await sql.unsafe(
    `ALTER TABLE _warehouse.raw_dated ADD CONSTRAINT recent CHECK ("on" >= '2000-01-01')`,
  );
  const stagedRows = new Latch();
  const datedFailed = new Latch();
  const stagedCommitted = new Latch();
  // staged flushes 1000 rows into its stage; dated's merge then breaks the
  // constraint; only then does staged reach its checkpoint.
  source.scripts = {
    staged: [
      ...flushed('staged', 's'),
      () => {
        stagedRows.open();
        return datedFailed.wait();
      },
      checkpoint('staged', { page: 1 }),
      () => stagedCommitted.open(),
    ],
    dated: [
      () => stagedRows.wait(),
      { stream: 'dated', data: { id: 'b', on: '1999-12-31' } },
      checkpoint('dated', { page: 1 }),
      () => {
        datedFailed.open();
        return stagedCommitted.wait();
      },
    ],
  };

  const error = await pipeline.run().then(
    () => assert.fail('dated should fail the run'),
    (error: unknown) => error,
  );

  assert.ok(error instanceof PipelineError, String(error));
  assert.equal((await loaded(sql, 'staged')).length, 1500);
  assert.deepEqual([...(await sql`SELECT id FROM marts.dated`)], [{ id: 'a' }]);
  assert.deepEqual(await savedStates(sql), [
    'dated={"page":0}',
    'staged={"page":1}',
  ]);
  assert.match(
    String(error.results[1]?.failures[0]?.error),
    /violates check constraint "recent"/,
  );
  assert.deepEqual(
    error.results.map(({ copy, count, failures }) => [
      copy.from.name,
      count,
      failures.length,
    ]),
    [
      ['staged', 1500, 0],
      ['dated', 0, 1],
    ],
  );
});

test('year 0000, which ISO counts astronomically, loads as 1 BC, and year 0001 stays AD', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const moments = new Stream({
    name: 'moments',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        on: { type: 'string', format: 'date', description: 'The on field.' },
        at: {
          type: 'string',
          format: 'date-time',
          description: 'The at field.',
        },
      },
      required: ['id', 'on', 'at'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  const source = new ScriptedSource([moments], {
    moments: [
      {
        stream: 'moments',
        data: { id: 'leap', on: '0000-02-29', at: '0000-06-01T12:00:00.000Z' },
      },
      {
        stream: 'moments',
        data: { id: 'first', on: '0001-01-01', at: '0001-01-01T00:00:00.000Z' },
      },
    ],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [new Copy(moments, destination.table('moments'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    [
      ...(await sql`
        SELECT id,
          "on" = '0001-02-29 BC'::date AS "onBC",
          "at" = '0001-06-01 12:00:00+00 BC'::timestamptz AS "atBC",
          "on" - 1 = '0001-12-31 BC'::date AS "dayBefore"
        FROM marts.moments ORDER BY id`),
    ],
    [
      { id: 'first', onBC: false, atBC: false, dayBefore: true },
      { id: 'leap', onBC: true, atBC: true, dayBefore: false },
    ],
  );
});

test('each recorded failure keeps the causes its error chains, such as why a connection failed', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  // A real fetch to a port nobody listens on: undici's "fetch failed",
  // whose cause says the connection was refused.
  await using listener = await new HttpServer(() => {}).serve(
    new TcpEndpoint(),
  );
  await listener.close();
  const refused = await fetch(`${listener.origin}/`).then(
    () => assert.fail('a closed port answered'),
    (error: unknown) =>
      Error.isError(error) ? error : assert.fail('fetch threw no Error'),
  );
  class Refusing extends ScriptedSource {
    opening: Error | null = null;

    protected override async open() {
      if (this.opening !== null) throw this.opening;
      return super.open();
    }
  }
  const files = scripted('files');
  const source = new Refusing([files], { files: [refused] });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(files, destination.table('files'), incremental('files')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const failures = async () => {
    await assert.rejects(pipeline.run(), PipelineError);
    const [copy] = await sql<
      { failures: { error: string; stacktrace: string }[] }[]
    >`SELECT failures FROM marts.extraction_coverage
      WHERE attempt_id = (SELECT latest_attempt_id FROM marts.sync_status)`;
    assert.ok(copy);
    return copy.failures;
  };

  const streamFailed = await failures();
  source.scripts = { files: [] };
  source.opening = refused;
  const openFailed = await failures();

  for (const recorded of [streamFailed, openFailed]) {
    assert.equal(recorded.length, 1);
    assert.equal(recorded[0]?.error, 'fetch failed');
    assert.match(
      recorded[0].stacktrace,
      /\[cause\]: Error: connect ECONNREFUSED 127\.0\.0\.1:\d+/,
    );
    assert.match(recorded[0].stacktrace, /code: 'ECONNREFUSED'/);
  }
});

test('a watch whose poll fails records the failure with the causes its error chains', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  // A real fetch to a port nobody listens on, as a source's poll fails when
  // its upstream refuses the connection.
  await using listener = await new HttpServer(() => {}).serve(
    new TcpEndpoint(),
  );
  await listener.close();
  const refused = await fetch(`${listener.origin}/`).then(
    () => assert.fail('a closed port answered'),
    (error: unknown) =>
      Error.isError(error) ? error : assert.fail('fetch threw no Error'),
  );
  // An upstream whose second check is refused, and whose third finds a
  // change.
  class RefusedOnce extends Gauge<number> {
    #reads = 0;

    protected async read(): Promise<number> {
      const read = this.#reads;
      this.#reads += 1;
      if (read === 1) throw refused;
      return read;
    }
  }
  class Polling extends ScriptedSource {
    override changeSignals(streams: readonly Stream[]) {
      return [{ gauge: new RefusedOnce(), streams, interval: 5, timeout: 5 }];
    }
  }
  const files = scripted('files');
  const source = new Polling([files], { files: [checkpoint('files', {})] });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(files, destination.table('files'), incremental('files')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watching = pipeline.watch({ signal: controller.signal });
  try {
    await watching.next();

    // A refused poll is a system failure: recorded, then read again at the
    // next check.
    const afterRefusal = await watching.next();

    assert.equal(afterRefusal.done, false);
    const [copy] = await sql<
      { failures: { error: string; stacktrace: string }[] }[]
    >`SELECT failures FROM marts.extraction_coverage
      WHERE attempt_id = (SELECT min(attempt_id) FROM marts.sync_attempts
        WHERE status = 'failed')`;
    assert.equal(copy?.failures[0]?.error, 'fetch failed');
    assert.match(
      copy.failures[0].stacktrace,
      /\[cause\]: Error: connect ECONNREFUSED 127\.0\.0\.1:\d+/,
    );
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('warehouse sync history distinguishes unchanged success, partial commits, failures and unfinished passes', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  let window = {
    startAt: '2020-01-01T00:00:00.000Z',
    endAt: '2021-01-01T00:00:00.000Z',
  };
  class Windowed extends ScriptedSource {
    override coverage() {
      return {
        description: 'Requested UTC [startAt, endAt).',
        selection: window,
      };
    }
  }
  const good = scripted('good');
  const bad = scripted('bad');
  const source = new Windowed([good, bad], {
    good: [record('good', 'g1', 1), checkpoint('good', {})],
    bad: [checkpoint('bad', {})],
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [good, bad].map(
          (stream) =>
            new Copy(
              stream,
              destination.table(stream.name),
              incremental(stream.name),
            ),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const run = () => pipeline.run();
  const status = async () => {
    const [row] = await sql<
      {
        status: string;
        failure_type: string | null;
        completed_at: Date | null;
        latest_attempt_id: string;
        last_successful_attempt_id: string | null;
        last_successful_sync_at: Date | null;
      }[]
    >`SELECT * FROM marts.sync_status`;
    assert.ok(row);
    return row;
  };
  await run();
  const first = await status();
  const [original] = await sql`SELECT loaded_at::text FROM marts.good`;
  assert.equal(first.status, 'succeeded');
  assert.equal(first.failure_type, null);
  assert.equal(first.latest_attempt_id, first.last_successful_attempt_id);
  const [empty] =
    await sql`SELECT status, written_count::int, selection, target_exists FROM marts.extraction_coverage WHERE stream = 'bad'`;
  assert.deepEqual(
    { ...empty },
    {
      status: 'succeeded',
      written_count: 0,
      selection: window,
      target_exists: true,
    },
  );

  source.scripts = {
    good: [checkpoint('good', {})],
    bad: [checkpoint('bad', {})],
  };
  const unchanged = await run();
  assert.ok(
    unchanged.every(({ count, deleted }) => count === 0 && deleted === 0),
  );
  const second = await status();
  assert.notEqual(
    second.last_successful_attempt_id,
    first.last_successful_attempt_id,
  );
  assert.ok(
    Number(second.last_successful_sync_at) >
      Number(first.last_successful_sync_at),
  );
  assert.deepEqual(
    [...(await sql`SELECT loaded_at::text FROM marts.good`)],
    [original],
  );

  window = { ...window, endAt: '2022-01-01T00:00:00.000Z' };
  source.scripts = {
    good: [checkpoint('good', {})],
    bad: [
      record('bad', 'committed', 1),
      checkpoint('bad', {}),
      record('bad', 'discarded', 1),
      new Error('lost page'),
    ],
  };
  await assert.rejects(run, PipelineError);
  const partial = await status();
  assert.equal(partial.status, 'partial');
  assert.equal(partial.failure_type, 'system');
  assert.equal(partial.last_successful_attempt_id, second.latest_attempt_id);
  assert.deepEqual(await loaded(sql, 'bad'), ['committed:1']);
  const [copy] = await sql<
    { failures: Record<string, unknown>[] }[]
  >`SELECT status, written_count::int, deleted_count::int, failures, selection
    FROM marts.extraction_coverage WHERE attempt_id = ${partial.latest_attempt_id} AND stream = 'bad'`;
  assert.deepEqual(
    {
      ...copy,
      failures: copy?.failures.map(({ stacktrace: _, ...failure }) => failure),
    },
    {
      status: 'partial',
      written_count: 1,
      deleted_count: 0,
      failures: [
        { partition: null, error: 'lost page', failure_type: 'system' },
      ],
      selection: window,
    },
  );
  assert.match(String(copy?.failures[0]?.stacktrace), /^Error: lost page\n/);
  const [prior] = await sql<
    { selection: { endAt: string } }[]
  >`SELECT selection FROM marts.extraction_coverage
    WHERE attempt_id = ${second.latest_attempt_id} AND stream = 'bad'`;
  assert.equal(prior?.selection.endAt, '2021-01-01T00:00:00.000Z');

  source.scripts = {
    good: [new Error('offline')],
    bad: [new Error('offline')],
  };
  await assert.rejects(run, PipelineError);
  assert.equal((await status()).status, 'failed');
  assert.equal((await status()).failure_type, 'system');
  assert.equal(
    (await status()).last_successful_attempt_id,
    second.latest_attempt_id,
  );

  // Read the durable running declaration from inside the public extraction flow.
  source.scripts = {
    good: [
      async () => {
        const running = await status();
        assert.equal(running.status, 'running');
        assert.equal(running.completed_at, null);
        assert.equal(
          running.last_successful_attempt_id,
          second.latest_attempt_id,
        );
        const pending =
          await sql`SELECT status, written_count FROM marts.extraction_coverage WHERE attempt_id = ${running.latest_attempt_id}`;
        assert.ok(
          pending.every(
            (row) => row.status === 'running' && row.written_count === null,
          ),
        );
      },
      checkpoint('good', {}),
    ],
    bad: [checkpoint('bad', {})],
  };
  await run();
  assert.equal((await status()).status, 'succeeded');
  // A new process runs the pipeline again, which installs the history again
  // and keeps what was recorded.
  source.scripts = {
    good: [checkpoint('good', {})],
    bad: [checkpoint('bad', {})],
  };
  const restarted = new PostgresSyncHistory({ url: database.connectionString });
  await new Pipeline({
    clock: globalThis,
    history: restarted,
    connections: pipeline.connections,
    admission: new SemaphoreSlim(pipeline.connections.length),
  }).run();
  assert.equal(
    (await sql`SELECT count(*)::int AS n FROM marts.sync_attempts`)[0]?.n,
    6,
  );
});

test('warehouse records failed partitions and validation errors without fabricating success', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const stream = new Stream({
    name: 'pages',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        site: { type: 'string', description: 'The site field.' },
        id: { type: 'string', description: 'Record id.' },
      },
      required: ['site', 'id'],
    },
    primaryKey: ['site', 'id'],
    partitionKey: ['site'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  class Sites extends ScriptedSource {
    override coverage() {
      return {
        description: 'Configured properties a and b.',
        selection: { sites: ['a', 'b'] },
      };
    }
    protected override partitions() {
      return [{ site: 'a' }, { site: 'b' }];
    }
    protected override async *extract(
      _configuration: CopyConfiguration,
      _state: unknown,
      partition: Partition | null,
    ) {
      yield* this.play(String(partition?.site));
    }
  }
  const source = new Sites([stream], {
    a: [
      { stream: 'pages', data: { site: 'a', id: '1' } },
      checkpoint('pages', {}),
    ],
    b: [new Error('property denied')],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const copy = new Copy(stream, destination.table('pages'), {
    id: 'pages',
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const connection = { name: 'sites', source, destination, steps: [copy] };
  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          ...connection,
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    PipelineError,
  );
  const [partial] = await sql<
    { failures: Record<string, unknown>[] }[]
  >`SELECT status, written_count::int, failures, selection FROM marts.extraction_coverage`;
  assert.deepEqual(
    {
      ...partial,
      failures: partial?.failures.map(
        ({ stacktrace: _, ...failure }) => failure,
      ),
    },
    {
      status: 'partial',
      written_count: 1,
      failures: [
        {
          partition: { site: 'b' },
          error: 'property denied',
          failure_type: 'system',
        },
      ],
      selection: { sites: ['a', 'b'] },
    },
  );
  assert.match(
    String(partial?.failures[0]?.stacktrace),
    /^Error: property denied\n/,
  );
  assert.equal(
    (await sql`SELECT last_successful_sync_at FROM marts.sync_status`)[0]
      ?.last_successful_sync_at,
    null,
  );

  // An incremental copy with no id is refused before it reads.
  await assert.rejects(
    new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          ...connection,
          steps: [
            new Copy(stream, destination.table('pages'), {
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
    /stable id/,
  );
  const [invalid] = await sql<
    {
      status: string;
      written_count: string | null;
      failures: { error: string }[];
    }[]
  >`SELECT c.status, c.written_count, c.failures FROM marts.extraction_coverage c JOIN marts.sync_status s ON s.latest_attempt_id = c.attempt_id`;
  assert.equal(invalid?.status, 'failed');
  assert.equal(invalid.written_count, null);
  assert.match(String(invalid.failures[0]?.error), /stable id/);
});

test('one pipeline loads each connection into its own target, and a failing connection leaves the other recorded as succeeded', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const connection = (
    name: string,
    scripts: Record<string, readonly Scripted[]>,
  ) => {
    const items = scripted('items');
    const destination = new PostgresDestination({
      url: database.connectionString,
    });
    return new Connection({
      name,
      source: new ScriptedSource([items], scripts),
      destination,
      steps: [
        new Copy(
          items,
          destination.table(`${name}_items`),
          incremental(`${name}:items`),
        ),
      ],
    });
  };
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      connection('notes', {
        items: [record('items', 'n1', 1), checkpoint('items', {})],
      }),
      connection('mail', { items: [new Error('mail denied')] }),
    ],
    admission: new SemaphoreSlim(2),
  });

  await assert.rejects(pipeline.run(), PipelineError);

  assert.deepEqual(
    [...(await sql`SELECT id FROM marts.notes_items`)],
    [{ id: 'n1' }],
  );
  assert.deepEqual(
    [
      ...(await sql`SELECT connector, status FROM marts.sync_status ORDER BY connector`),
    ],
    [
      { connector: 'mail', status: 'failed' },
      { connector: 'notes', status: 'succeeded' },
    ],
  );
  assert.deepEqual(
    [
      ...(await sql`SELECT a.connector, c.target_table, c.status FROM marts.extraction_coverage c
        JOIN marts.sync_attempts a ON a.attempt_id = c.attempt_id ORDER BY a.connector`),
    ],
    [
      { connector: 'mail', target_table: 'mail_items', status: 'failed' },
      { connector: 'notes', target_table: 'notes_items', status: 'succeeded' },
    ],
  );
});

test('each watch pass is recorded under its own connection when it completes', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  class Twice extends ScriptedSource {
    override changeSignals(streams: readonly Stream[]) {
      return [
        { gauge: new UpstreamGauge(1), streams, interval: 50, timeout: 50 },
      ];
    }
  }
  const connection = (name: string) => {
    const items = scripted('items');
    const destination = new PostgresDestination({
      url: database.connectionString,
    });
    return new Connection({
      name,
      source: new Twice([items], {
        items: [record('items', name, 1), checkpoint('items', {})],
      }),
      destination,
      steps: [
        new Copy(
          items,
          destination.table(`${name}_items`),
          incremental(`${name}:items`),
        ),
      ],
    });
  };
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [connection('notes'), connection('mail')],
    admission: new SemaphoreSlim(2),
  });

  const controller = new AbortController();
  const passes: string[] = [];
  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    const { connection } = event;
    passes.push(connection.name);
    if (passes.length === 4) controller.abort();
  }

  assert.deepEqual(passes.toSorted(), ['mail', 'mail', 'notes', 'notes']);
  const attempts = await sql<
    { connector: string; status: string }[]
  >`SELECT connector, status FROM marts.sync_attempts`;
  assert.deepEqual(
    attempts
      .map(({ connector, status }) => `${connector}:${status}`)
      .toSorted(),
    ['mail:succeeded', 'mail:succeeded', 'notes:succeeded', 'notes:succeeded'],
  );
  // Each pass closes its own attempt when it finishes, not when the watch
  // ends: a connection's earlier attempt is closed before its next one opens.
  // The two connections run at once, so their timestamps may tie.
  const overlapping = await sql`
    SELECT earlier.connector FROM marts.sync_attempts earlier
    JOIN marts.sync_attempts later ON later.connector = earlier.connector
      AND later.attempt_id > earlier.attempt_id
    WHERE earlier.completed_at > later.started_at`;
  assert.deepEqual([...overlapping], []);
});

test('stream_status keeps each stream own latest outcome when a watch pass reads only what changed', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const a = scripted('a');
  const b = scripted('b');
  class Changes extends ScriptedSource {
    override changeSignals() {
      return [
        {
          gauge: new UpstreamGauge(1),
          streams: [a],
          interval: 50,
          timeout: 50,
        },
        {
          gauge: new UpstreamGauge(0),
          streams: [b],
          interval: 50,
          timeout: 50,
        },
      ];
    }
  }
  const source = new Changes([a, b], {
    a: [record('a', 'a1', 1), checkpoint('a', {})],
    b: [new Error('b denied')],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [a, b].map(
          (stream) =>
            new Copy(
              stream,
              destination.table(stream.name),
              incremental(stream.name),
            ),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const controller = new AbortController();
  let passes = 0;
  for await (const event of pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  })) {
    if (event.kind !== 'pass') continue;
    if (++passes === 2) controller.abort();
  }

  assert.deepEqual(
    [...(await sql`SELECT connector, status FROM marts.sync_status`)],
    [{ connector: 'notes', status: 'succeeded' }],
  );
  assert.deepEqual(
    [
      ...(await sql`SELECT stream, status, last_successful_attempt_id IS NOT NULL AS succeeded_once, target_table
        FROM marts.stream_status ORDER BY stream`),
    ],
    [
      {
        stream: 'a',
        status: 'succeeded',
        succeeded_once: true,
        target_table: 'a',
      },
      {
        stream: 'b',
        status: 'failed',
        succeeded_once: false,
        target_table: 'b',
      },
    ],
  );
  const [streamA] =
    await sql`SELECT latest_attempt_id, last_successful_attempt_id FROM marts.stream_status WHERE stream = 'a'`;
  const [latest] = await sql`SELECT latest_attempt_id FROM marts.sync_status`;
  assert.equal(streamA?.latest_attempt_id, latest?.latest_attempt_id);
  assert.equal(streamA?.last_successful_attempt_id, latest?.latest_attempt_id);
});

// A described stream loaded with a stored file field and a reader view.
async function readerNotes(url: string, files: LocalFiles) {
  const history = new PostgresSyncHistory({ url: url });
  const stream = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'One row per note.',
      properties: {
        id: { type: 'integer', description: 'Note ID.' },
        title: { type: 'string', description: 'Note title.' },
      },
      required: ['id', 'title'],
    },
    primaryKey: ['id'],
    sourceDefinedCursor: true,
    supportedSyncModes: ['full_refresh', 'incremental'],
    emitsDeletes: true,
    supportsFileTransfer: true,
  });
  const source = new Messages(stream);
  const destination = new PostgresDestination({
    url,
  });
  const copy = new Copy(
    stream,
    destination.table('notes', (columns) => [
      ...PostgresColumns.fromSchema(stream.jsonSchema),
      columns.text('ref').from(stream.file.store(files)),
    ]),
    {
      id: 'notes',
      syncMode: 'incremental',
      destinationSyncMode: 'append_dedup',
    },
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history,
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [copy],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return { stream, source, destination, copy, pipeline };
}

test('a reader view shows exactly the loaded columns and their descriptions, follows changes without being recreated, and never locks readers out', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-reader-pg-');

  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const path = join(scratch.path, 'note.txt');
  await writeFile(path, 'body');
  const files = new LocalFiles({ directory: join(scratch.path, 'files') });
  const { stream, source, destination, copy, pipeline } = await readerNotes(
    database.connectionString,
    files,
  );
  source.messages = [
    { stream: 'notes', data: { id: 1, title: 'First' }, file: path },
    { stream: 'notes', data: { id: 2, title: 'Second' }, file: null },
  ];
  await pipeline.run();

  const view = async () => [
    ...(await sql<
      { id: string; title: string; ref: string | null; loaded_at: Date }[]
    >`SELECT id, title, ref, loaded_at FROM marts.notes ORDER BY id`),
  ];
  const [first, second] = await view();
  assert.equal(
    await readFile(join(files.directory, String(first?.ref)), 'utf8'),
    'body',
  );
  assert.equal(second?.ref, null);
  const descriptions = async (relation: string) => [
    ...(await sql<
      { name: string; description: string | null }[]
    >`SELECT a.attname AS name, col_description(a.attrelid, a.attnum) AS description
        FROM pg_attribute a WHERE a.attrelid = ${relation}::regclass AND a.attnum > 0 ORDER BY a.attnum`),
  ];
  const viewColumns = await descriptions('marts.notes');
  assert.deepEqual(
    viewColumns.map(({ name }) => name),
    ['id', 'title', 'ref', 'loaded_at'],
  );
  assert.deepEqual(await descriptions('_warehouse.raw_notes'), [
    ...viewColumns,
    {
      name: 'committed_in',
      description:
        'Number of the commit that last wrote this row: the row of _warehouse._elt_commits with this number tells when, and in which load.',
    },
    { name: '_elt_row_hash', description: null },
  ]);
  assert.equal(
    viewColumns[2]?.description,
    `${files.reference} NULL when the source file is unavailable.`,
  );
  const [comments] =
    await sql`SELECT obj_description('marts.notes'::regclass) AS view,
      obj_description('_warehouse.raw_notes'::regclass) AS "table"`;
  assert.match(String(comments?.view), /One row per note\./);
  assert.equal(comments?.view, comments?.table);

  const oid = async () =>
    (
      await sql<{ oid: number }[]>`SELECT 'marts.notes'::regclass::oid AS oid`
    )[0]?.oid;
  const created = await oid();
  source.messages = [
    { stream: 'notes', data: { id: 1, title: 'Renamed' }, file: path },
    { type: 'DELETE', stream: 'notes', key: { id: 2 } },
  ];
  await pipeline.run();
  assert.deepEqual(
    (await view()).map(({ id, title }) => ({ id, title })),
    [{ id: '1', title: 'Renamed' }],
  );
  assert.equal(await oid(), created);

  // A prepared load stays open while the source reads; readers of the view
  // it keeps must not wait behind it.

  await using load = await destination.load({
    clock: globalThis,
    connection: 'test',
    signal: new AbortController().signal,
  });

  await using _stage = await load.prepare(
    new CopyConfiguration(stream, copy.modes, copy.to.fileReads),
    copy.to,
    { writer: copy.writer(source), reloading: false },
  );
  const blocking = await sql`SELECT mode FROM pg_locks
        WHERE relation = 'marts.notes'::regclass AND pid <> pg_backend_pid()
        AND mode = 'AccessExclusiveLock'`;
  assert.deepEqual([...blocking], []);
  await sql.begin(async (reader) => {
    await reader`SET LOCAL lock_timeout = '200ms'`;
    assert.equal(
      (await reader`SELECT count(*)::int AS n FROM marts.notes`)[0]?.n,
      1,
    );
  });
});

test('a run publishes the catalog in marts, which lists each reader view and its columns under their descriptions', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-catalog-pg-');

  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const files = new LocalFiles({ directory: join(scratch.path, 'files') });
  const { source, pipeline } = await readerNotes(
    database.connectionString,
    files,
  );
  source.messages = [
    { stream: 'notes', data: { id: 1, title: 'First' }, file: null },
  ];

  await pipeline.run();

  assert.deepEqual(
    [
      ...(await sql`SELECT kind, name, data_type, description FROM marts.catalog
          WHERE name = 'notes' OR name LIKE 'notes.%' ORDER BY name`),
    ],
    [
      {
        kind: 'view',
        name: 'notes',
        data_type: null,
        description: (
          await sql<
            { description: string | null }[]
          >`SELECT obj_description('marts.notes'::regclass) AS description`
        )[0]?.description,
      },
      {
        kind: 'column',
        name: 'notes.id',
        data_type: 'bigint',
        description: 'Note ID.',
      },
      {
        kind: 'column',
        name: 'notes.loaded_at',
        data_type: 'timestamp with time zone',
        description: (
          await sql<
            { description: string | null }[]
          >`SELECT col_description('marts.notes'::regclass, 4) AS description`
        )[0]?.description,
      },
      {
        kind: 'column',
        name: 'notes.ref',
        data_type: 'text',
        description: `${files.reference} NULL when the source file is unavailable.`,
      },
      {
        kind: 'column',
        name: 'notes.title',
        data_type: 'text',
        description: 'Note title.',
      },
    ],
  );
});

test('a reader view needs every column described and refuses a view it did not create', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );

  await using scratch = await new TemporaryFiles().directory('elt-reader-pg-');

  const files = new LocalFiles({ directory: scratch.path });
  const undescribed = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      properties: { id: { type: 'integer' }, title: { type: 'string' } },
    },
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  assert.throws(
    () =>
      destination.validate(
        new CopyConfiguration(undescribed, {
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
        destination.table('notes'),
      ),
    /Reader view marts\.notes needs JSON Schema descriptions for the stream, id, title of stream notes/,
  );

  await sql`CREATE VIEW marts.notes AS SELECT 1 AS id`;
  const definition = async () =>
    (
      await sql<
        { d: string }[]
      >`SELECT pg_get_viewdef('marts.notes'::regclass) AS d`
    )[0]?.d;
  const before = await definition();
  const { source, pipeline } = await readerNotes(
    database.connectionString,
    files,
  );
  source.messages = [{ stream: 'notes', data: { id: 1, title: 'A' } }];
  await assert.rejects(pipeline.run(), (error: unknown) => {
    assert.ok(error instanceof PipelineError);
    assert.match(
      String(error.cause),
      /"marts"\."notes" is not a view of exactly "_warehouse"\."raw_notes"/,
    );
    return true;
  });
  assert.equal(await definition(), before);
  assert.equal(
    (await sql`SELECT to_regclass('_warehouse.raw_notes') AS t`)[0]?.t,
    null,
  );
});

test('string formats load exactly: microsecond times typed, finer ones as text that orders as time, decimals and int64 exact', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const ledger = new Stream({
    name: 'ledger',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', format: 'int64', description: 'Record id.' },
        version: {
          type: 'string',
          format: 'date-time',
          precision: 7,
          description: 'Record version.',
        },
        amount: {
          type: 'string',
          format: 'decimal',
          precision: 19,
          scale: 4,
          description: 'The amount field.',
        },
        ratio: {
          type: 'string',
          format: 'decimal',
          description: 'The ratio field.',
        },
        at: {
          type: 'string',
          format: 'date-time',
          precision: 6,
          description: 'The at field.',
        },
        local: {
          type: 'string',
          format: 'date-time-local',
          precision: 3,
          description: 'The local field.',
        },
        exact: {
          type: 'string',
          format: 'date-time-local',
          precision: 7,
          description: 'The exact field.',
        },
        clock: {
          type: 'string',
          format: 'time-local',
          precision: 0,
          description: 'The clock field.',
        },
        bytes: {
          type: 'string',
          contentEncoding: 'base64',
          description: 'The bytes field.',
        },
        ids: {
          type: 'array',
          description: 'Ids.',
          items: { type: 'string', format: 'int64' },
        },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['incremental'],
    emitsDeletes: true,
  });
  const source = new Messages(ledger);
  const entry = (id: string, version: string, amount: string) => ({
    id,
    version,
    amount,
    ratio: '0.5',
    at: '2025-01-02T03:04:05.123456Z',
    local: '2024-02-29T12:00:00.250',
    exact: '9999-12-31T23:59:59.9999999',
    clock: '23:59:59',
    bytes: 'AAEC/w==',
    ids: ['9007199254740993', '-9223372036854775808'],
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source,
        destination,
        steps: [
          new Copy(ledger, destination.table('ledger'), {
            id: 'ledger',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
            cursorField: 'version',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  // Typed microseconds would round both versions to .123456 and tie.
  source.messages = rows(ledger, [
    entry('9223372036854775807', '2025-01-02T03:04:05.1234561Z', '-0.5000'),
    entry(
      '9223372036854775807',
      '2025-01-02T03:04:05.1234567Z',
      '922337203685477.5807',
    ),
    entry('1', '2025-01-02T03:04:05.0000000Z', '0.0000'),
  ]);
  await pipeline.run();

  assert.deepEqual(
    await sql`SELECT column_name, data_type, numeric_precision, numeric_scale FROM information_schema.columns WHERE table_schema = '_warehouse' AND table_name = 'raw_ledger' AND column_name <> 'loaded_at' ORDER BY ordinal_position`.then(
      (columns) =>
        columns.map(
          ({ column_name, data_type, numeric_precision, numeric_scale }) =>
            [column_name, data_type, numeric_precision, numeric_scale].join(
              ' ',
            ),
        ),
    ),
    [
      'id bigint 64 0',
      'version text  ',
      'amount numeric 19 4',
      'ratio numeric  ',
      'at timestamp with time zone  ',
      'local timestamp without time zone  ',
      'exact text  ',
      'clock time without time zone  ',
      'bytes bytea  ',
      'ids jsonb  ',
      'committed_in integer 32 0',
      '_elt_row_hash text  ',
    ],
  );
  assert.deepEqual(
    await sql`SELECT id::text, version, amount::text, ratio::text, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS at, to_char(local, 'YYYY-MM-DD"T"HH24:MI:SS.MS') AS local, exact, clock::text, encode(bytes, 'base64') AS bytes, ids FROM marts.ledger ORDER BY id DESC`.then(
      (loaded) => loaded.map((row) => ({ ...row })),
    ),
    [
      {
        ...entry(
          '9223372036854775807',
          '2025-01-02T03:04:05.1234567Z',
          '922337203685477.5807',
        ),
      },
      { ...entry('1', '2025-01-02T03:04:05.0000000Z', '0.0000') },
    ],
  );

  source.messages = [
    {
      type: 'DELETE',
      stream: 'ledger',
      key: { id: '9223372036854775807' },
      cursor: '2025-01-02T03:04:05.1234568Z',
    },
  ];
  await pipeline.run();
  assert.deepEqual(
    await sql<{ id: string }[]>`SELECT id::text FROM marts.ledger`.then(
      (loaded) => loaded.map(({ id }) => id),
    ),
    ['1'],
  );
});

test('tables and reader views whose names sanitize alike, or pass 63 bytes, stay apart, and a rerun adopts its own views', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const sha8 = (name: string) => hash('sha256', name).slice(0, 8);
  const long = 'x'.repeat(70);
  const sharing = `${'x'.repeat(60)}${'y'.repeat(10)}`;
  // Each name a host asks for, and the one the documented rule gives it: a
  // name sanitizing changes keeps a hash of itself; one past 63 bytes keeps
  // its first 54 bytes and a hash.
  const names: (readonly [string, string])[] = [
    ['dbo.a b', `dbo_a_b_${sha8('dbo.a b')}`],
    ['dbo.a_b', `dbo_a_b_${sha8('dbo.a_b')}`],
    ['_elt_items', `elt_items_${sha8('_elt_items')}`],
    [long, `${'x'.repeat(54)}_${sha8(long)}`],
    [sharing, `${'x'.repeat(54)}_${sha8(sharing)}`],
  ];
  const tables = names.map(([name, stored], index) => ({
    name,
    stored,
    stream: new Stream({
      name: `s${index}`,
      jsonSchema: {
        type: 'object',
        description: `Stream ${index}.`,
        properties: { id: { type: 'string', description: 'Id.' } },
        required: ['id'],
      },
      primaryKey: ['id'],
      supportedSyncModes: ['full_refresh'],
    }),
  }));
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: new ScriptedSource(
          tables.map(({ stream }) => stream),
          Object.fromEntries(
            tables.map(({ stream }) => [
              stream.name,
              [{ stream: stream.name, data: { id: stream.name } }],
            ]),
          ),
        ),
        destination,
        steps: tables.map(
          ({ name, stream }) =>
            new Copy(stream, destination.table(name), {
              id: stream.name,
              syncMode: 'full_refresh',
              destinationSyncMode: 'overwrite',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  await pipeline.run();

  // The raw table of each is raw_ and the reader name, under the same rule.
  const fitted = (name: string) =>
    Buffer.byteLength(name) > 63 ? `${name.slice(0, 54)}_${sha8(name)}` : name;
  for (const { stored, stream } of tables) {
    const read = async (schema: string, relation: string) =>
      (
        await sql<
          { id: string }[]
        >`SELECT id FROM ${sql(schema)}.${sql(relation)}`
      ).map(({ id }) => id);
    assert.deepEqual(await read('_warehouse', fitted(`raw_${stored}`)), [
      stream.name,
    ]);
    assert.deepEqual(await read('marts', stored), [stream.name]);
  }
});

test('a reset of a partition named by a renamed field replaces only that partition', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const items = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        'Account Id': { type: 'string', description: 'The Account Id field.' },
        id: { type: 'string', description: 'Record id.' },
      },
    },
    primaryKey: ['Account Id', 'id'],
    partitionKey: ['Account Id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  let script: Record<string, SourceMessage[]> = {};
  class Accounts extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'accounts';
    protected readonly catalog = new Catalog([items]);
    protected override partitions() {
      return [{ 'Account Id': 'a' }, { 'Account Id': 'b' }];
    }
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(
      _configuration: CopyConfiguration,
      _state: unknown,
      partition: Partition | null,
    ) {
      yield* script[String(partition?.['Account Id'])] ?? [];
    }
  }
  const item = (account: string, id: string) => ({
    stream: 'items',
    data: { 'Account Id': account, id },
  });
  const state = (pass: number) => ({
    type: 'STATE' as const,
    stream: 'items',
    state: { pass },
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: new Accounts(),
        destination,
        steps: [
          new Copy(items, destination.table('items'), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const loaded = async () =>
    (
      await sql<
        { account: string; id: string }[]
      >`SELECT "Account_Id" AS account, id FROM marts.items ORDER BY 1, 2`
    ).map(({ account, id }) => `${account}${id}`);

  script = {
    a: [item('a', '1'), item('a', '2'), state(1)],
    b: [item('b', '1'), state(1)],
  };
  await pipeline.run();
  script = {
    a: [{ type: 'RESET', stream: 'items' }, item('a', '3'), state(2)],
    b: [state(2)],
  };
  await pipeline.run();

  assert.deepEqual(await loaded(), ['a3', 'b1']);
});

test('a reset replaces its partition, or the whole table, at the next commit; a failure before the checkpoint keeps rows and checkpoint', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const schema = {
    type: 'object',
    description: 'A test record.',
    properties: {
      account: { type: 'string', description: 'The account field.' },
      id: { type: 'string', description: 'Record id.' },
    },
  } as const;
  const items = new Stream({
    name: 'items',
    jsonSchema: schema,
    primaryKey: ['account', 'id'],
    partitionKey: ['account'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  const table = new Stream({
    name: 'table',
    jsonSchema: schema,
    primaryKey: ['account', 'id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  // What each partition of items, and the table, emits on the next run.
  let script: Record<string, (SourceMessage | Error)[]> = {};
  const received: unknown[] = [];
  class Resetting extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'resetting';
    protected readonly catalog = new Catalog([items, table]);
    protected override partitions() {
      return [{ account: 'a' }, { account: 'b' }];
    }
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(
      configuration: CopyConfiguration,
      state: unknown,
      partition: Partition | null,
    ) {
      const name = String(partition?.account ?? configuration.stream.name);
      received.push([name, state]);
      for (const message of script[name] ?? []) {
        if (Error.isError(message)) throw message;
        yield message;
      }
    }
  }
  const record = (stream: string, account: string, id: string) => ({
    stream,
    data: { account, id },
  });
  const reset = (stream: string) => ({ type: 'RESET' as const, stream });
  const state = (stream: string, pass: number) => ({
    type: 'STATE' as const,
    stream,
    state: { pass },
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const selection = {
    syncMode: 'incremental',
    destinationSyncMode: 'append_dedup',
  } as const;
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: new Resetting(),
        destination,
        steps: [
          new Copy(items, destination.table('items'), {
            id: 'items',
            ...selection,
          }),
          new Copy(table, destination.table('table'), {
            id: 'table',
            ...selection,
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const loaded = async () =>
    (
      await sql<
        { stream: string; account: string; id: string }[]
      >`SELECT 'items' AS stream, account, id FROM marts.items UNION ALL SELECT 'table', account, id FROM marts."table" ORDER BY 1, 2, 3`
    ).map(({ stream, account, id }) => `${stream} ${account}${id}`);

  script = {
    a: [
      record('items', 'a', '1'),
      record('items', 'a', '2'),
      state('items', 1),
    ],
    b: [record('items', 'b', '1'), state('items', 1)],
    table: [
      record('table', 'x', '1'),
      record('table', 'x', '2'),
      state('table', 1),
    ],
  };
  await pipeline.run();
  // a1 and x1 vanished upstream; only a reset can tell.
  script = {
    a: [reset('items'), record('items', 'a', '2'), state('items', 2)],
    b: [state('items', 2)],
    table: [reset('table'), record('table', 'x', '2'), state('table', 2)],
  };
  await pipeline.run();
  assert.deepEqual(await loaded(), ['items a2', 'items b1', 'table x2']);

  // b commits after a failed, so a reset a dropped must not reach b's commit.
  script = {
    a: [reset('items'), record('items', 'a', '3'), new Error('gone')],
    b: [record('items', 'b', '2'), state('items', 3)],
    table: [reset('table'), new Error('gone')],
  };
  await assert.rejects(pipeline.run(), PipelineError);
  assert.deepEqual(await loaded(), [
    'items a2',
    'items b1',
    'items b2',
    'table x2',
  ]);
  script = {};
  received.length = 0;
  await pipeline.run();
  assert.deepEqual(received, [
    ['a', { pass: 2 }],
    ['b', { pass: 3 }],
    ['table', { pass: 2 }],
  ]);
});

test('a stream whose shape changes is evolved in place under its reader view, keeping its rows and checkpoint; a value that will not cast fails by column, and a reader holding the view delays the change to the next run', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const received: unknown[] = [];
  // Each run discovers its stream anew, as a database source does.
  const history = new PostgresSyncHistory({ url: database.connectionString });
  const pipeline = (
    properties: Properties,
    data: readonly object[],
    required: string[] = [],
  ) => {
    const stream = new Stream({
      name: 'items',
      jsonSchema: {
        type: 'object',
        description: 'Items.',
        properties,
        required,
      },
      primaryKey: ['id'],
      supportedSyncModes: ['incremental'],
      sourceDefinedCursor: true,
      emitsDeletes: true,
    });
    class Discovered extends Messages {
      protected override async *extract(
        configuration: CopyConfiguration,
        state?: unknown,
      ) {
        received.push(state);
        yield* super.extract(configuration);
      }
    }
    const source = new Discovered(stream);
    source.messages = rows(stream, data);
    return new Pipeline({
      clock: globalThis,
      history,
      connections: [
        new Connection({
          name: 'test',
          source,
          destination,
          steps: [
            new Copy(stream, destination.table('items'), {
              id: 'items',
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  };
  const run = (...args: Parameters<typeof pipeline>) => pipeline(...args).run();
  const id = { type: 'string', description: 'Id.' } as const;
  const name = { type: 'string', description: 'Name.' } as const;
  const shape = async () =>
    (
      await sql<
        { attname: string; type: string; description: string | null }[]
      >`SELECT a.attname, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull, col_description('marts.items'::regclass, a.attnum) AS description FROM pg_attribute a WHERE a.attrelid = 'marts.items'::regclass AND a.attnum > 0 ORDER BY a.attnum`
    ).map(
      ({ attname, type, description }) =>
        `${attname} ${type} ${String(description)}`,
    );
  const nullable = async (column: string) =>
    (
      await sql<
        { nullable: boolean }[]
      >`SELECT NOT attnotnull AS nullable FROM pg_attribute WHERE attrelid = '_warehouse.raw_items'::regclass AND attname = ${column}`
    )[0]?.nullable;
  const loaded = async () =>
    (await sql`SELECT * FROM marts.items ORDER BY id`).map(
      ({ loaded_at: _, committed_in: __, ...row }) => ({ ...row }),
    );

  await run({ id, name }, [{ id: '1', name: 'one' }]);
  await run({ id, name: { ...name, description: 'Display name.' } }, [
    { id: '1', name: 'one' },
  ]);
  assert.deepEqual(received.splice(0), [null, {}]);
  assert.ok((await shape()).includes('name text Display name.'));

  // A column added keeps the row the upstream no longer sends, then a
  // retype casts it in place; the checkpoint carries on through both.
  const size = { type: ['integer', 'null'], description: 'Size.' } as const;
  await run({ id, name, size }, [{ id: '2', name: 'two', size: 3 }]);
  assert.deepEqual(await loaded(), [
    { id: '1', name: 'one', size: null },
    { id: '2', name: 'two', size: '3' },
  ]);
  const text = { type: ['string', 'null'], description: 'Size.' } as const;
  await run({ id, name, size: text }, []);
  assert.deepEqual(await loaded(), [
    { id: '1', name: 'one', size: null },
    { id: '2', name: 'two', size: '3' },
  ]);
  assert.ok((await shape()).includes('size text Size.'));
  const note = { type: 'string', description: 'Note.' } as const;
  await run(
    { id, name, size: text, note },
    [{ id: '3', name: 'three', size: 'L', note: 'n' }],
    ['id', 'name', 'note'],
  );
  assert.equal(await nullable('note'), true);
  assert.deepEqual(received.splice(0), [{}, {}, {}]);

  // 'L' will not cast back to an integer.
  for (const _ of [1, 2])
    await assert.rejects(run({ id, name, size, note }, []), (error) => {
      assert.ok(error instanceof PipelineError);
      assert.match(String(error.errors[0]), /"_warehouse"\."raw_items"/);
      assert.match(String(error.errors[0]), /bigint/);
      return true;
    });
  assert.equal((await loaded()).length, 3);

  // A reader that holds the view outlasts the change's wait; the next run
  // evolves the table, whose reader view leaves out the fields the stream
  // removed, and keeps every row and every column.
  {
    await using reader = postgres(database.connectionString, {
      max: 1,
      onnotice: () => {},
    });
    await reader.begin(async (sql) => {
      await sql`SELECT * FROM marts.items`;
      await assert.rejects(run({ id, name }, []), /lock timeout/);
    });
  }
  assert.ok((await shape()).includes('size text Size.'));
  await run({ id, name }, []);
  assert.deepEqual(await loaded(), [
    { id: '1', name: 'one' },
    { id: '2', name: 'two' },
    { id: '3', name: 'three' },
  ]);
  assert.deepEqual(
    (
      await sql<
        { attname: string }[]
      >`SELECT attname FROM pg_attribute WHERE attrelid = '_warehouse.raw_items'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum`
    ).map(({ attname }) => attname),
    [
      'id',
      'name',
      'loaded_at',
      'committed_in',
      '_elt_row_hash',
      'size',
      'note',
    ],
  );
  await pipeline({ id, name, size }, []).clear();
  await run({ id, name, size }, [{ id: '4', name: 'four', size: 4 }]);
  assert.deepEqual(await loaded(), [{ id: '4', name: 'four', size: '4' }]);
});

test('a load holds no transaction while the source reads, so a run over many tables holds none of their locks', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const streams = Array.from(
    { length: 50 },
    (_, index) =>
      new Stream({
        name: `t${index}`,
        jsonSchema: {
          type: 'object',
          description: 'A test record.',
          properties: { id: { type: 'string', description: 'Record id.' } },
        },
        primaryKey: ['id'],
        supportedSyncModes: ['incremental'],
        sourceDefinedCursor: true,
        emitsDeletes: true,
      }),
  );
  const held: number[] = [];
  class Many extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'many';
    protected readonly catalog = new Catalog(streams);
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(configuration: CopyConfiguration) {
      // A lock table shared by the whole server runs out past a few
      // thousand tables held in one transaction.
      if (configuration.stream === streams[0]) {
        // Relations a load creates are invisible to other sessions until it
        // commits, so count their locks without naming them.
        const [locks] =
          await sql`SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'relation' AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND pid <> pg_backend_pid()`;
        held.push(Number(locks?.n));
      }
      yield { stream: configuration.stream.name, data: { id: '1' } };
      yield {
        type: 'STATE' as const,
        stream: configuration.stream.name,
        state: {},
      };
    }
  }
  const destination = new PostgresDestination({
    url: database.connectionString,
  });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: new Many(),
        destination,
        steps: streams.map(
          (stream) =>
            new Copy(stream, destination.table(stream.name), {
              id: stream.name,
              syncMode: 'incremental',
              destinationSyncMode: 'append_dedup',
            }),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(held, [0]);
  assert.deepEqual(
    await sql<{ n: number }[]>`SELECT count(*)::int AS n FROM marts.t49`.then(
      (rows) => rows.map((row) => row.n),
    ),
    [1],
  );
});

test('a reset reloads into a hidden table: readers keep the old rows until the stream ends, a failed reload resumes, and a new reset discards it', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const items = new Stream({
    name: 'items',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });
  // A step that holds the read between two checkpoints until the test lets it go.
  const pause = Symbol('pause');
  let script: (SourceMessage | Error | typeof pause)[] = [];
  const received: unknown[] = [];
  const reached = new Latch();
  const gate = new Latch();
  class Scripted extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'scripted';
    protected readonly catalog = new Catalog([items]);
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract(
      _configuration: CopyConfiguration,
      state: unknown,
    ) {
      received.push(state);
      for (const step of script) {
        if (Error.isError(step)) throw step;
        if (step === pause) {
          reached.open();
          await gate.wait();
          continue;
        }
        yield step;
      }
    }
  }
  const row = (id: string) => ({ stream: 'items', data: { id } });
  const reset = { type: 'RESET' as const, stream: 'items' };
  const state = (at: string) => ({
    type: 'STATE' as const,
    stream: 'items',
    state: { at },
  });
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: new Scripted(),
        destination,
        steps: [
          new Copy(items, destination.table('items'), {
            id: 'items',
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const visible = async () =>
    (await sql<{ id: string }[]>`SELECT id FROM marts.items ORDER BY id`).map(
      ({ id }) => id,
    );

  script = [row('a1'), row('a2'), state('a')];
  await pipeline.run();

  // Chunk 1 of the reload committed; readers on another connection still
  // see the previous rows.
  script = [reset, row('b1'), state('b1'), pause, row('b2'), state('b')];
  const reloading = pipeline.run();
  await reached.wait();
  const during = await visible();
  gate.open();
  await reloading;
  assert.deepEqual(during, ['a1', 'a2']);
  assert.deepEqual(await visible(), ['b1', 'b2']);

  // A reload that fails keeps the previous rows visible and resumes.
  script = [reset, row('c1'), state('c1'), new Error('gone')];
  await assert.rejects(pipeline.run(), PipelineError);
  assert.deepEqual(await visible(), ['b1', 'b2']);
  script = [row('c2'), state('c')];
  await pipeline.run();
  assert.deepEqual(await visible(), ['c1', 'c2']);

  // A reset while a reload is open starts it over without the stale rows.
  script = [reset, row('d1'), state('d1'), new Error('gone')];
  await assert.rejects(pipeline.run(), PipelineError);
  script = [reset, row('e1'), state('e')];
  await pipeline.run();
  assert.deepEqual(await visible(), ['e1']);
  assert.deepEqual(received.slice(1), [
    { at: 'a' },
    { at: 'b' },
    { at: 'c1' },
    { at: 'c' },
    { at: 'd1' },
  ]);
});

test('rows past one JSON string stage in batches by size, and a record too large to send fails its stream naming its column and key', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const docs = new Stream({
    name: 'docs',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: {
        id: { type: 'string', description: 'Record id.' },
        body: { type: 'string', description: 'Note body.' },
        notes: { type: 'string', description: 'The notes field.' },
      },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
  });
  let records: Record<string, string>[] = [];
  class Documents extends LiveSource {
    override coverage() {
      return { description: 'test', selection: {} };
    }

    protected override async open() {
      return new AsyncDisposableStack();
    }

    readonly identity = 'documents';
    protected readonly catalog = new Catalog([docs]);
    override changeSignals(streams: readonly Stream[]) {
      return filled(streams);
    }
    protected override async *extract() {
      for (const data of records) yield { stream: 'docs', data };
    }
  }
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'test',
        source: new Documents(),
        destination,
        steps: [
          new Copy(docs, destination.table('docs'), {
            syncMode: 'full_refresh',
            destinationSyncMode: 'overwrite',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const stored = async () =>
    [
      ...(await sql`SELECT count(*)::int AS rows, min(length(body)) AS shortest FROM marts.docs`),
    ][0];

  // 600 rows of 1 MB add up past V8's longest string, so they cannot travel
  // as one batch.
  const megabyte = 'x'.repeat(2 ** 20);
  records = Array.from({ length: 600 }, (_, index) => ({
    id: String(index),
    body: megabyte,
    notes: '',
  }));
  await pipeline.run();
  assert.deepEqual({ ...(await stored()) }, { rows: 600, shortest: 2 ** 20 });

  // Two 270 MB values make one row longer than any string V8 can build.
  const huge = 'x'.repeat(270_000_000);
  records = [{ id: 'huge', body: huge, notes: huge }];
  const error = await pipeline.run().then(
    () => assert.fail('the huge record should fail its stream'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof PipelineError, String(error));
  assert.match(
    String(error.results[0]?.failures[0]?.error),
    /"_warehouse"\."raw_docs" with key \{"id":"huge"\} is too large to stage: its largest value, in column body, is 270000000 bytes/,
  );
  assert.deepEqual({ ...(await stored()) }, { rows: 600, shortest: 2 ** 20 });
});

// The store of one stream of the checked source. A watch starts with a
// check of every stream, so the first read gives a version at once. Each
// later read waits for the next check event, and the version moves when that
// check names the stream.
class CheckedStore extends Gauge<number> implements AsyncDisposable {
  readonly #stream: Stream;
  readonly #checks: ReturnType<typeof on>;
  // The checks that this store has not read yet.
  readonly #unread: (readonly unknown[])[];
  #version = 0;

  constructor(stream: Stream, checks: EventEmitter) {
    super();
    this.#stream = stream;
    this.#unread = [[stream]];
    // Subscribed now, so a check event before the read waits for it.
    this.#checks = on(checks, 'check');
  }

  protected async read(): Promise<number> {
    const changed = this.#unread.shift() ?? (await this.#nextCheck());
    if (changed.includes(this.#stream)) this.#version += 1;
    return this.#version;
  }

  // The streams that the next check event names, or none when the watch
  // stopped and disposed this store while the read waited.
  async #nextCheck(): Promise<readonly unknown[]> {
    const next = await this.#checks.next();
    if (next.done) return [];
    // A check event carries the streams that changed.
    const emitted: unknown[] = next.value;
    assert.ok(Array.isArray(emitted[0]));
    const changed: unknown[] = emitted[0];
    return changed;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#checks[Symbol.asyncDispose]();
  }
}

// Two streams of one record each, a read the test can make fail, and one
// store for each stream that the test checks: each check event is one check
// of every store, naming the streams that changed since the previous check,
// possibly none.
class CheckedSource extends Source {
  readonly identity = 'checked';
  readonly checks = new EventEmitter();
  readonly failing = new Set<string>();
  // When the test says a stream's upstream last matched its own upstream, as
  // an app's store that the app writes only while it runs; none means live.
  readonly upstreamAsOf = new Map<string, Date>();
  readonly a = new Stream({
    name: 'a',
    jsonSchema: {
      type: 'object',
      description: 'A test record.',
      properties: { id: { type: 'string', description: 'Record id.' } },
      required: ['id'],
    },
    supportedSyncModes: ['full_refresh'],
  });
  readonly b = new Stream(Object.assign({}, this.a, { name: 'b' }));
  protected readonly catalog = new Catalog([this.a, this.b]);

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(stream: Stream): Promise<Upstream> {
    const at = this.upstreamAsOf.get(stream.name);
    return at === undefined ? { kind: 'live' } : { kind: 'periodic', at };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return streams.map((stream) => ({
      gauge: new CheckedStore(stream, this.checks),
      streams: [stream],
      interval: 5,
      // A read waits for the test's next check event.
      timeout: 60_000,
    }));
  }

  protected override async *extract(configuration: CopyConfiguration) {
    const { name } = configuration.stream;
    if (this.failing.has(name)) throw new Error(`${name} cannot be read`);
    yield { stream: name, data: { id: 'one' } };
  }
}

// The timers of the process with a wall time that its test moves, so a check
// comes after a pass by the time that the test says.
function movedClock() {
  let now = Date.UTC(2026, 0, 1);
  return {
    Date: { now: () => now },
    performance,
    setTimeout,
    clearTimeout,
    // Moves the wall time, and gives the time it reads then.
    elapse(ms: number): Date {
      now += ms;
      return new Date(now);
    },
  };
}

// The checked source loaded into the warehouse with its
// sync history, and what readers see of each stream and of the connector.
async function checkedPipeline(
  url: string,
  sql: postgres.Sql,
  clock: PipelineClock = globalThis,
) {
  const source = new CheckedSource();
  const destination = new PostgresDestination({ url });
  const history = new PostgresSyncHistory({ url });
  const pipeline = new Pipeline({
    clock,
    history,
    connections: [
      new Connection({
        name: 'checked',
        source,
        destination,
        steps: [
          new Copy(source.a, destination.table('a')),
          new Copy(source.b, destination.table('b')),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const streams = async () =>
    Object.fromEntries(
      (
        await sql<
          {
            stream: string;
            last_successful_sync_at: Date | null;
            current_as_of: Date | null;
          }[]
        >`SELECT stream, last_successful_sync_at, current_as_of FROM marts.stream_status ORDER BY stream`
      ).map(({ stream, ...times }) => [stream, times]),
    );
  const connector = async () =>
    (
      await sql<
        { current_as_of: Date | null }[]
      >`SELECT current_as_of FROM marts.sync_status`
    )[0]?.current_as_of;
  const startedAt = async () =>
    (
      await sql<
        { started_at: Date }[]
      >`SELECT started_at FROM marts.sync_attempts ORDER BY attempt_id DESC LIMIT 1`
    )[0]?.started_at;
  // Waits until what a reader sees meets done.
  const until = (
    done: (seen: Awaited<ReturnType<typeof streams>>) => boolean,
    signal: AbortSignal,
  ) =>
    waitFor(
      async () => {
        const seen = await streams();
        assert.ok(done(seen), `never happened: ${JSON.stringify(seen)}`);
      },
      { signal, interval: 50 },
    );
  return { source, pipeline, streams, connector, startedAt, until };
}

test('under a watch, a stream whose change fails to load stays current only as of before that change, and so does its connector, while the others move on with the next check, in Postgres', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const clock = movedClock();
  const { source, pipeline, streams, connector, until } = await checkedPipeline(
    database.connectionString,
    sql,
    clock,
  );
  const controller = new AbortController();
  const watching = pipeline.watch({ signal: controller.signal });
  try {
    await watching.next();
    const loaded = await streams();

    // Both change, so this check vouches for neither; only b loads.
    source.failing.add('a');
    source.checks.emit('check', [source.a, source.b]);
    const pass = await watching.next();
    const checked = clock.elapse(1000);
    source.checks.emit('check', []);
    await until((seen) => Number(seen.b?.current_as_of) >= +checked, t.signal);

    const seen = await streams();
    assert.ok(!pass.done);
    assert.strictEqual(pass.value.kind, 'pass');
    assert.equal(pass.value.outcomes[0]?.failures.length, 1);
    assert.deepEqual(seen.a?.current_as_of, loaded.a?.current_as_of);
    assert.deepEqual(await connector(), loaded.a?.current_as_of);
    assert.ok(Number(seen.b?.current_as_of) >= +checked);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('under a watch, a check that finds nothing changed makes each stream current as of the check, while its last successful sync stays the pass, in Postgres', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const clock = movedClock();
  const { source, pipeline, streams, until } = await checkedPipeline(
    database.connectionString,
    sql,
    clock,
  );
  const controller = new AbortController();
  const watching = pipeline.watch({ signal: controller.signal });
  try {
    await watching.next();
    const loaded = await streams();

    const checked = clock.elapse(1000);
    source.checks.emit('check', []);
    await until(
      (seen) =>
        Object.values(seen).every(
          ({ current_as_of }) => Number(current_as_of) >= +checked,
        ),
      t.signal,
    );

    const seen = await streams();
    for (const stream of ['a', 'b']) {
      assert.ok(Number(loaded[stream]?.current_as_of) < +checked);
      assert.deepEqual(
        seen[stream]?.last_successful_sync_at,
        loaded[stream]?.last_successful_sync_at,
      );
    }
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('a run makes a stream current only as of when its source says its upstream last matched, if that came first, and the connector as of its oldest stream, in Postgres', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const { source, pipeline, streams, connector, startedAt } =
    await checkedPipeline(database.connectionString, sql);
  // As WhatsApp's store stays as of when the app quit.
  const stopped = new Date('2026-10-20T20:34:45.000Z');
  source.upstreamAsOf.set('a', stopped);

  await pipeline.run();

  const seen = await streams();
  assert.deepEqual(seen.a?.current_as_of, stopped);
  assert.deepEqual(seen.b?.current_as_of, await startedAt());
  assert.deepEqual(await connector(), stopped);
});

test('a source that says its upstream matched after the pass began leaves the stream current as of the pass, in Postgres', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const { source, pipeline, streams, startedAt } = await checkedPipeline(
    database.connectionString,
    sql,
  );
  source.upstreamAsOf.set('a', new Date(Date.now() + 3_600_000));

  await pipeline.run();

  assert.deepEqual((await streams()).a?.current_as_of, await startedAt());
});

test('under a watch, a check while the source says its upstream stopped keeps the stream current as of then, not as of the check, in Postgres', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const clock = movedClock();
  const { source, pipeline, streams, until } = await checkedPipeline(
    database.connectionString,
    sql,
    clock,
  );
  const controller = new AbortController();
  const watching = pipeline.watch({ signal: controller.signal });
  try {
    await watching.next();
    // The app that writes a's upstream quits after the pass.
    const stopped = clock.elapse(1000);
    source.upstreamAsOf.set('a', stopped);

    const checked = clock.elapse(1000);
    source.checks.emit('check', []);
    await until((seen) => Number(seen.b?.current_as_of) >= +checked, t.signal);

    assert.deepEqual((await streams()).a?.current_as_of, stopped);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('a run makes each stream it loaded current as of when its pass began, and the connector current only once every stream has loaded, in Postgres', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 2, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const { source, pipeline, streams, connector, startedAt } =
    await checkedPipeline(database.connectionString, sql);
  source.failing.add('b');

  await assert.rejects(pipeline.run(), PipelineError);
  const partly = {
    streams: await streams(),
    connector: await connector(),
    startedAt: await startedAt(),
  };
  source.failing.clear();
  await pipeline.run();

  assert.deepEqual(partly.streams.a?.current_as_of, partly.startedAt);
  assert.equal(partly.streams.b?.current_as_of, null);
  assert.equal(partly.connector, null);
  const started = await startedAt();
  assert.deepEqual((await streams()).a?.current_as_of, started);
  assert.deepEqual((await streams()).b?.current_as_of, started);
  assert.deepEqual(await connector(), started);
});

test('a load’s transaction gives back the value of its work', async () => {
  await using database = await databases.database();
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  await using load = await PostgresLoad.open(
    database.connectionString,
    { connector: 'docs' },
    { clock: globalThis, retention: destination.retention },
    undefined,
  );

  const value = await load.queryable.transaction(async () => 42);

  assert.equal(value, 42);
});

test('a load’s transaction runs on the load’s own connection, so its next call sees the session the transaction left', async () => {
  await using database = await databases.database();
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  await using load = await PostgresLoad.open(
    database.connectionString,
    { connector: 'docs' },
    { clock: globalThis, retention: destination.retention },
    undefined,
  );

  await load.queryable.transaction(async (transaction) => {
    await transaction.query('CREATE TEMP TABLE load_session_mark (id int)', []);
  });
  const rows = await load.queryable.query(
    "SELECT to_regclass('pg_temp.load_session_mark') IS NOT NULL AS seen",
    [],
  );

  assert.deepEqual(
    rows.map((row) => row.seen),
    [true],
  );
});
