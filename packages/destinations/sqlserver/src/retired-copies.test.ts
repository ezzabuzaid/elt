import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Catalog,
  Connection,
  Copy,
  type DeclaredDataset,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  Source,
  type SourceMessage,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  ComputedDataset,
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  type SqlServerTable,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({ environment: process.env });
const emulation = await SqlServer.emulation({ environment: process.env });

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
type Notes = Readonly<Record<string, readonly { id: string; text: string }[]>>;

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
  login: SqlServerLogin,
  into: SqlServerDestination,
  rows: Notes,
  {
    name = 'notes',
    id = (stream: string) => stream,
    derived = () => [],
  }: {
    name?: string;
    id?: (stream: string) => string;
    derived?: (
      tables: readonly SqlServerTable[],
    ) => readonly DeclaredDataset<SqlServerTable>[];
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
          snapshot: () => rows[stream] ?? [],
        } as const,
      ]),
    ),
  });
  const streams = Object.keys(rows).map(
    (name) => [name, into.table(name)] as const,
  );
  return new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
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
const bare = (login: SqlServerLogin) =>
  new Pipeline<SqlServerTable>({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [],
    admission: new SemaphoreSlim(1),
  });

async function all(login: SqlServerLogin, statement: string) {
  await using connection = new SqlServerDatabase(login).dataSource();
  return (await connection.query(statement, {})).map((row) =>
    Object.fromEntries(Object.entries(row)),
  );
}

// Each table of the database that holds a text of the retired copy, each
// relation named after it, and each of its checkpoints. The store keeps the
// epoch of a reset checkpoint, which fences its live owner, and the sync
// history keeps the names of the streams.
async function left(login: SqlServerLogin): Promise<string[]> {
  const relations = await all(
    login,
    `SELECT o.name, RTRIM(o.type) AS kind, QUOTENAME(SCHEMA_NAME(o.schema_id)) + N'.' + QUOTENAME(o.name) AS qualified
     FROM sys.objects AS o WHERE SCHEMA_NAME(o.schema_id) IN (N'marts', N'_warehouse') AND o.type IN ('U', 'V') ORDER BY o.name`,
  );
  const names: string[] = [];
  for (const { name, kind, qualified } of relations)
    if (
      String(name).includes('secrets') ||
      (kind === 'U' &&
        (await all(login, `SELECT * FROM ${String(qualified)}`)).some((row) =>
          /(?:my|older|another) secret/i.test(JSON.stringify(row)),
        ))
    )
      names.push(String(name));
  const states = await all(
    login,
    `SELECT c.stream FROM _warehouse.zukhruf_checkpoints AS c JOIN _warehouse.zukhruf_checkpoint_states AS s ON s.id = c.id WHERE c.stream LIKE '%secrets%'`,
  );
  return names.concat(states.map(({ stream }) => String(stream)));
}

const listed = (
  copies: Awaited<ReturnType<Pipeline<SqlServerTable>['retired']>>,
) =>
  copies.map(({ record: { stream, relation }, rows }) => ({
    stream,
    relation,
    rows,
  }));

const secrets = { stream: 'secrets', relation: 'secrets', rows: 2 };

// A database of its own for one test, which keeps row versions for readers,
// with the warehouse that a host applies before the first load.
const database = async () => {
  const scratch = await sqlServer.database();
  const login: SqlServerLogin = {
    ...scratch.config,
    trustServerCertificate: true,
  };
  await using admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${scratch.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${scratch.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  await warehouse.apply(admin, { rows: 'keep' });
  return {
    login,
    into: new SqlServerDestination({ login }),
    [Symbol.asyncDispose]: () => scratch[Symbol.asyncDispose](),
  };
};

test(
  'a stream that a new version of a connector dropped is counted, and dropping it leaves its table, view, history and checkpoint nowhere, while the other copy goes on',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    await version(login, into, {
      ...both,
      secrets: [{ id: 's0', text: 'older secret' }],
    }).run();
    await version(login, into, both).run();
    const next = version(login, into, kept);

    const retired = await next.retired('notes', into);
    const counted = listed(retired);
    const before = await left(login);
    await next.drop(retired, { files: [] });

    assert.notDeepEqual(before, []);
    assert.deepEqual(
      {
        counted,
        left: await left(login),
        again: await next.retired('notes', into),
        kept: await all(login, 'SELECT id FROM marts.kept'),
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
  },
);

test(
  'a pipeline that declares no connection drops what a connection loaded by its name, and the same drop again changes nothing',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    await version(login, into, both).run();
    await version(
      login,
      into,
      { others: both.secrets },
      { name: 'others' },
    ).run();
    const pipeline = bare(login);

    const retired = await pipeline.retired('notes', into);
    await pipeline.drop(retired, { files: [] });
    await pipeline.drop(retired, { files: [] });

    assert.deepEqual(
      {
        retired: listed(retired).map(({ relation }) => relation),
        views: await all(
          login,
          `SELECT name FROM sys.views WHERE name IN ('kept', 'secrets', 'others')`,
        ),
        others: (await all(login, 'SELECT id FROM marts.others')).length,
      },
      { retired: ['kept', 'secrets'], views: [{ name: 'others' }], others: 2 },
    );
  },
);

test(
  'a target that another connection took over after it was listed is neither dropped nor forgotten',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    const first = version(login, into, both);
    await first.run();
    const pipeline = bare(login);
    const retired = await pipeline.retired('notes', into);
    await first.clear();
    const taker = version(
      login,
      into,
      { secrets: [{ id: 'n1', text: 'mine' }] },
      { name: 'taker', id: () => 'taker' },
    );
    await taker.run();

    await pipeline.drop(retired, { files: [] });

    assert.deepEqual(
      {
        rows: await all(login, 'SELECT id FROM marts.secrets'),
        notes: await pipeline.retired('notes', into),
        taker: listed(await pipeline.retired('taker', into)),
      },
      {
        rows: [{ id: 'n1' }],
        notes: [],
        taker: [{ stream: 'secrets', relation: 'secrets', rows: 1 }],
      },
    );
  },
);

test(
  'a copy that the pipeline declares is not retired, also under a new name of its connection, and a drop of it is refused',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    await version(login, into, both).run();
    const renamed = version(login, into, both, { name: 'renamed' });

    const retired = await bare(login).retired('notes', into);

    assert.deepEqual(await renamed.retired('notes', into), []);
    await assert.rejects(renamed.drop(retired, { files: [] }), {
      message:
        'Stream kept of connection notes is declared; clear its copy instead',
    });
    assert.equal((await all(login, 'SELECT id FROM marts.kept')).length, 1);
  },
);

test(
  'a target that a view of the host reads is emptied in place of dropped, so the view keeps working',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    await version(login, into, both).run();
    await all(
      login,
      'CREATE VIEW marts.mine AS SELECT COUNT(*) AS n FROM marts.secrets',
    );
    const next = version(login, into, kept);

    await next.drop(await next.retired('notes', into), { files: [] });

    assert.deepEqual(
      {
        mine: await all(login, 'SELECT n FROM marts.mine'),
        rows: await all(login, 'SELECT id FROM marts.secrets'),
        held: await left(login),
        again: await next.retired('notes', into),
      },
      {
        mine: [{ n: 0 }],
        rows: [],
        held: ['raw_secrets', 'secrets'],
        again: [],
      },
    );
  },
);

test(
  'a drop removes what a dataset made of the rows, and one that it could not empty keeps the copies listed for the same drop again',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    const derived = (from: readonly SqlServerTable[]) => [
      new ComputedDataset({
        into,
        name: 'loud',
        description: 'Made of the notes.',
        from,
        compute: new Loud(),
      }),
    ];
    await version(login, into, both, { derived }).run();
    const next = version(login, into, kept, { derived });
    const made = (await all(login, 'SELECT id FROM marts.loud')).length;
    await all(
      login,
      `CREATE TRIGGER _warehouse.refuse ON _warehouse.raw_loud INSTEAD OF DELETE AS THROW 50000, N'refused', 1`,
    );

    await assert.rejects(
      next.drop(await next.retired('notes', into), { files: [] }),
      DerivedDatasetError,
    );
    const refused = await next.retired('notes', into);
    await all(login, 'DROP TRIGGER _warehouse.refuse');
    await next.drop(refused, { files: [] });

    assert.deepEqual(
      {
        made,
        refused: listed(refused),
        left: await left(login),
        loud: await all(login, 'SELECT id FROM marts.loud'),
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
  },
);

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

test(
  'a drop removes the stored files, and is refused before anything goes without their storage',
  { skip: emulation },
  async () => {
    await using scratch = await database();
    const { login, into } = scratch;
    await using folder = await new TemporaryFiles().directory('elt-retired-');
    const note = join(folder.path, 'note.txt');
    await writeFile(note, 'my secret file');
    await using files = into.files();
    await new Pipeline({
      clock: globalThis,
      history: new SqlServerSyncHistory({ login }),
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
    const pipeline = bare(login);
    const retired = await pipeline.retired('documents', into);
    const stored = async () =>
      (await all(login, 'SELECT name FROM _warehouse._elt_files')).length;

    await assert.rejects(pipeline.drop(retired, { files: [] }), {
      message: /stored the files of field ref in .*; give that storage/,
    });
    const refused = { stored: await stored(), rows: listed(retired) };
    await pipeline.drop(retired, { files: [files] });

    assert.deepEqual(
      { refused, stored: await stored() },
      {
        refused: {
          stored: 1,
          rows: [{ stream: 'documents', relation: 'documents', rows: 1 }],
        },
        stored: 0,
      },
    );
  },
);
