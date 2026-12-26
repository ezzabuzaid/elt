import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type DeclaredDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  type SQLiteTable,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

const noteSchema = {
  description: 'One note.',
  type: 'object',
  properties: {
    id: { description: 'Id of the note.', type: 'string' },
    text: { description: 'Text of the note.', type: 'string' },
  },
  required: ['id', 'text'],
} as const;

const reads = ['id', 'text'] as const;

// Each text in capitals.
class Loud extends UniformRule<
  string,
  { loud: { type: 'text'; description: string } },
  typeof reads
> {
  readonly key = { name: 'id', description: 'Note id.' };
  readonly output = {
    loud: { type: 'text', description: 'The text in capitals.' },
  } as const;
  readonly batch = 10;
  readonly concurrency = 1;
  readonly reads = reads;
  readonly read = (row: LoadedRow<'id' | 'text'>) => ({
    key: String(row.id),
    input: String(row.text),
  });
  async madeBy() {
    return 'loud-v1';
  }
  async compute(texts: readonly string[]) {
    return texts.map((text) => ({ value: { loud: text.toUpperCase() } }));
  }
}

const incremental = {
  syncMode: 'incremental',
  destinationSyncMode: 'append_dedup',
} as const;

// The rows of the streams of a connector, by the stream's name.
type Note = { readonly id: string; readonly text: string };
type Notes = Readonly<
  Record<string, readonly Note[] | (() => AsyncIterable<Note>)>
>;

const kept = { kept: [{ id: 'k1', text: 'open words' }] };
const both = {
  ...kept,
  secrets: [
    { id: 's1', text: 'my secret words' },
    { id: 's2', text: 'another secret' },
  ],
};

// A version of a connector: a pipeline of one connection that copies each of
// the streams of rows into the table of its name.
function version(
  into: SQLiteDestination,
  rows: Notes,
  {
    name = 'notes',
    id = (stream: string) => stream,
    derived = () => [],
  }: {
    name?: string;
    id?: (stream: string) => string;
    derived?: (
      tables: readonly SQLiteTable[],
    ) => readonly DeclaredDataset<SQLiteTable>[];
  } = {},
) {
  const source = new IterableSource({
    identity: 'notes',
    streams: Object.fromEntries(
      Object.keys(rows).map((stream) => [
        stream,
        {
          description: 'Notes.',
          jsonSchema: noteSchema,
          primaryKey: ['id'],
          deletions: 'closed-world',
          snapshot: () => {
            const given = rows[stream] ?? [];
            return typeof given === 'function' ? given() : given;
          },
        } as const,
      ]),
    ),
  });
  const streams = Object.keys(rows).map(
    (name) => [name, into.table(name)] as const,
  );
  return new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name,
        source,
        destination: into,
        steps: streams.map(
          ([stream, table]) =>
            new Copy({ name: stream }, table, {
              id: id(stream),
              ...incremental,
            }),
        ),
      }),
    ],
    derived: derived(streams.map(([, table]) => table)),
    admission: new SemaphoreSlim(1),
  });
}

// A pipeline that declares no connection, as a host whose connector is gone.
const bare = () =>
  new Pipeline<SQLiteTable>({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [],
    admission: new SemaphoreSlim(1),
  });

function all(path: string, sql: string) {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
}

function run(path: string, sql: string) {
  using database = open(path);
  database.exec(sql);
}

// Each table of the file that holds a text of the retired copy, each table and
// view named after it, and each of its checkpoints. The store keeps the epoch
// of a reset checkpoint, which fences its live owner, and the sync history
// keeps the names of the streams.
const left = (path: string) => [
  ...all(path, 'SELECT type, name FROM sqlite_schema ORDER BY name')
    .filter(
      ({ type, name }) =>
        /secrets/.test(String(name)) ||
        (type === 'table' &&
          all(path, `SELECT * FROM "${String(name)}"`).some((row) =>
            /(?:my|older|another) secret/i.test(JSON.stringify(row)),
          )),
    )
    .map(({ name }) => String(name)),
  ...all(
    path,
    `SELECT stream AS name FROM zukhruf_checkpoint_states WHERE stream LIKE '%secrets%'`,
  ).map(({ name }) => String(name)),
];

const listed = (
  copies: Awaited<ReturnType<Pipeline<SQLiteTable>['retired']>>,
) =>
  copies.map(({ record: { stream, relation }, rows }) => ({
    stream,
    relation,
    rows,
  }));

const secrets = { stream: 'secrets', relation: 'secrets', rows: 2 };

const file = async () => {
  const scratch = await new TemporaryFiles().directory('elt-retired-');
  const path = join(scratch.path, 'warehouse.sqlite');
  return {
    path,
    into: withWarehouse(new SQLiteDestination({ path })),
    [Symbol.asyncDispose]: () => scratch[Symbol.asyncDispose](),
  };
};

test('a stream that a new version of a connector dropped is counted, and dropping it leaves its table, view, history and checkpoint nowhere, while the other copy goes on', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  await version(into, {
    ...both,
    secrets: [{ id: 's0', text: 'older secret' }],
  }).run();
  await version(into, both).run();
  const next = version(into, kept);

  const retired = await next.retired('notes', into);
  const counted = listed(retired);
  const before = left(path);
  await next.drop(retired, { files: [] });

  assert.notDeepEqual(before, []);
  assert.deepEqual(
    {
      counted,
      left: left(path),
      again: await next.retired('notes', into),
      kept: all(path, 'SELECT id FROM kept'),
      loaded: (await next.run()).map(({ count }) => count),
    },
    {
      counted: [secrets],
      left: [],
      again: [],
      kept: [{ id: 'k1' }],
      loaded: [0],
    },
  );
});

test('a pipeline that declares no connection drops what a connection loaded by its name, and the same drop again changes nothing', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  await version(into, both).run();
  await version(into, { others: both.secrets }, { name: 'others' }).run();
  const pipeline = bare();

  const retired = await pipeline.retired('notes', into);
  await pipeline.drop(retired, { files: [] });
  await pipeline.drop(retired, { files: [] });

  assert.deepEqual(
    {
      retired: listed(retired).map(({ relation }) => relation),
      views: all(
        path,
        `SELECT name FROM sqlite_schema WHERE name IN ('kept', 'secrets', 'others')`,
      ),
      others: all(path, 'SELECT id FROM others').length,
    },
    { retired: ['kept', 'secrets'], views: [{ name: 'others' }], others: 2 },
  );
});

test('a target that another connection took over after it was listed is neither dropped nor forgotten', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  const first = version(into, both);
  await first.run();
  const pipeline = bare();
  const retired = await pipeline.retired('notes', into);
  await first.clear();
  const taker = version(
    into,
    { secrets: [{ id: 'n1', text: 'mine' }] },
    { name: 'taker', id: () => 'taker' },
  );
  await taker.run();

  await pipeline.drop(retired, { files: [] });

  assert.deepEqual(
    {
      rows: all(path, 'SELECT id FROM secrets'),
      notes: await pipeline.retired('notes', into),
      taker: listed(await pipeline.retired('taker', into)),
    },
    {
      rows: [{ id: 'n1' }],
      notes: [],
      taker: [{ stream: 'secrets', relation: 'secrets', rows: 1 }],
    },
  );
});

test('a drop fences a live run of the retired copy, which then writes nothing', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  await version(into, both).run();
  const [asked, answer] = [new Latch(), new Latch()];
  const old = version(into, {
    ...kept,
    async *secrets() {
      asked.open();
      await answer.wait();
      yield { id: 's3', text: 'my secret of late' };
    },
  })
    .run()
    .catch((error: unknown) => error);
  await asked.wait();
  const next = version(into, kept);

  await next.drop(await next.retired('notes', into), { files: [] });
  answer.open();

  assert.ok((await old) instanceof PipelineError);
  assert.deepEqual(left(path), []);
});

test('a copy that the pipeline declares is not retired, also under a new name of its connection, and a drop of it is refused', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  await version(into, both).run();
  const renamed = version(into, both, { name: 'renamed' });

  const retired = await bare().retired('notes', into);

  assert.deepEqual(await renamed.retired('notes', into), []);
  await assert.rejects(renamed.drop(retired, { files: [] }), {
    message:
      'Stream kept of connection notes is declared; clear its copy instead',
  });
  assert.equal(all(path, 'SELECT id FROM kept').length, 1);
});

test('a target that a view of the host reads is emptied in place of dropped, so the view keeps working', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  await version(into, both).run();
  run(path, 'CREATE VIEW mine AS SELECT count(*) AS n FROM secrets');
  const next = version(into, kept);

  await next.drop(await next.retired('notes', into), { files: [] });

  assert.deepEqual(
    {
      mine: all(path, 'SELECT n FROM mine'),
      rows: all(path, 'SELECT id FROM secrets'),
      held: left(path),
      again: await next.retired('notes', into),
    },
    { mine: [{ n: 0 }], rows: [], held: ['raw_secrets', 'secrets'], again: [] },
  );
});

test('a drop removes what a dataset made of the rows, and one that it could not empty keeps the copies listed for the same drop again', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  const derived = (from: readonly SQLiteTable[]) => [
    new ComputedDataset({
      into,
      name: 'loud',
      description: 'Made of the notes.',
      from,
      compute: new Loud(),
    }),
  ];
  await version(into, both, { derived }).run();
  const next = version(into, kept, { derived });
  const made = all(path, 'SELECT id FROM loud').length;
  run(
    path,
    `CREATE TRIGGER refuse BEFORE DELETE ON raw_loud BEGIN SELECT raise(ABORT, 'refused'); END`,
  );

  await assert.rejects(
    next.drop(await next.retired('notes', into), { files: [] }),
    DerivedDatasetError,
  );
  const refused = await next.retired('notes', into);
  run(path, 'DROP TRIGGER refuse');
  await next.drop(refused, { files: [] });

  assert.deepEqual(
    {
      made,
      refused: listed(refused),
      left: left(path),
      loud: all(path, 'SELECT id FROM loud'),
      again: await next.retired('notes', into),
    },
    {
      made: 3,
      refused: [{ ...secrets, rows: 0 }],
      left: [],
      loud: [{ id: 'k1' }],
      again: [],
    },
  );
});

const documents = new Stream({
  name: 'documents',
  jsonSchema: {
    type: 'object',
    description: 'A document with a file.',
    properties: { id: { type: 'string', description: 'Document id.' } },
    required: ['id'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['full_refresh'],
  supportsFileTransfer: true,
});

// One document with its file.
class Documents extends Source {
  readonly identity = 'documents';
  protected readonly catalog = new Catalog([documents]);
  readonly #file: string;

  constructor(file: string) {
    super();
    this.#file = file;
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
    yield { stream: 'documents', data: { id: 'd1' }, file: this.#file };
  }
}

test('a drop removes the stored files, and is refused before anything goes without their storage', async () => {
  await using warehouse = await file();
  const { path, into } = warehouse;
  const note = `${path}.txt`;
  await writeFile(note, 'my secret file');
  await using files = into.files();
  await new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'documents',
        source: new Documents(note),
        destination: into,
        steps: [
          new Copy(
            documents,
            into.table('documents', (c) => [
              c.text('id'),
              c.text('ref').from(documents.file.store(files)),
            ]),
          ),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
  const pipeline = bare();
  const retired = await pipeline.retired('documents', into);
  const stored = () => all(path, 'SELECT name FROM _elt_files').length;

  await assert.rejects(pipeline.drop(retired, { files: [] }), {
    message: /stored the files of field ref in .*; give that storage/,
  });
  const refused = { stored: stored(), rows: listed(retired) };
  await pipeline.drop(retired, { files: [files] });

  assert.deepEqual(
    { refused, stored: stored() },
    {
      refused: {
        stored: 1,
        rows: [{ stream: 'documents', relation: 'documents', rows: 1 }],
      },
      stored: 0,
    },
  );
});
