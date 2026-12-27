import assert from 'node:assert/strict';
import { hash, randomBytes } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import {
  Latency,
  Proxy,
  type Toxic,
  type ToxicStub,
  Vanish,
} from '@zukhruf/chaos';
import { TemporaryFiles } from '@zukhruf/fs';
import { Server, TcpEndpoint } from '@zukhruf/net';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type LoadedRow,
  Pipeline,
  type RuleResult,
  Source,
  type SourceMessage,
  Stream,
  UniformRule,
  type Upstream,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// How soon a pass ends after its stop, over any link: a host has 30 s before
// macOS kills it, and other work to end in them.
const stopLimitMs = 10_000;

// An uplink that sends rate bytes in each second, from a socket whose client
// waits while the link is full.
class Uplink implements Toxic {
  readonly stream = 'upstream';
  readonly #rate: number;

  constructor(rate: number) {
    this.#rate = rate;
  }

  async pipe(chunks: AsyncIterable<Buffer>, stub: ToxicStub): Promise<void> {
    for await (const chunk of chunks) {
      if (!stub.signal.aborted)
        await new Promise<void>((sent) => {
          stub.clock.setTimeout(sent, (chunk.length / this.#rate) * 1000);
        });
      await stub.write(chunk);
    }
  }
}

// A database, and a proxy in front of it whose link a test makes slow or
// silent.
async function linkedDatabase() {
  await using stack = new AsyncDisposableStack();
  const database = stack.use(await databases.database());
  const proxy = stack.use(
    new Proxy(
      { host: database.host, port: database.port },
      { clock: globalThis },
    ),
  );
  const hop = stack.use(
    await new Server(proxy.forward, { allowHalfOpen: true }).serve(
      new TcpEndpoint(),
    ),
  );
  const sql = stack.adopt(
    postgres(database.connectionString, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const proxied = new URL(database.connectionString);
  proxied.hostname = hop.address.address;
  proxied.port = String(hop.address.port);
  const resources = stack.move();
  return {
    proxied: proxied.href,
    sql,
    // Puts the toxics on each connection through the proxy, open or new, until
    // the returned disposal.
    link(...toxics: readonly Toxic[]): Disposable {
      const added = new DisposableStack();
      for (const toxic of toxics) added.use(proxy.add(toxic));
      return added;
    },
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}

const stream = (name: string) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      description: 'A row of the test.',
      properties: { id: { type: 'string', description: 'Row id.' } },
      required: ['id'],
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh'],
    supportsFileTransfer: true,
  });

// Gives the messages of each stream that a test sets.
class Rows extends Source {
  readonly identity = 'rows';
  protected readonly catalog: Catalog;
  readonly #messages: (stream: Stream) => AsyncIterable<SourceMessage>;

  constructor(
    streams: readonly Stream[],
    messages: (stream: Stream) => AsyncIterable<SourceMessage>,
  ) {
    super();
    this.catalog = new Catalog(streams);
    this.#messages = messages;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override extract({ stream }: { stream: Stream }) {
    return this.#messages(stream);
  }
}

// A pipeline that replaces the row of one file, which it stores in the
// database over the link of database. Its first run stored a note, and the next
// one reads a video of 40 MiB, before which it calls reading.
async function videoImport(
  database: Awaited<ReturnType<typeof linkedDatabase>>,
  reading: () => void,
) {
  await using stack = new AsyncDisposableStack();
  const scratch = stack.use(await new TemporaryFiles().directory('elt-stop-'));
  const note = join(scratch.path, 'note.txt');
  await writeFile(note, 'note');
  const video = join(scratch.path, 'video.mp4');
  const bytes = randomBytes(40 * 1024 * 1024);
  await writeFile(video, bytes);
  const reads = [
    () => note,
    () => {
      reading();
      return video;
    },
  ];
  const documents = stream('documents');
  const destination = new PostgresDestination({ url: database.proxied });
  const files = stack.use(destination.files());
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.proxied }),
    connections: [
      new Connection({
        name: 'documents',
        source: new Rows([documents], async function* () {
          yield {
            stream: 'documents',
            data: { id: 'd1' },
            file: reads.shift()?.() ?? video,
          };
        }),
        destination,
        steps: [
          new Copy(
            documents,
            destination.table('documents', (c) => [
              c.text('id'),
              c.text('ref').from(documents.file.store(files)),
            ]),
            { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' },
          ),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  await pipeline.run();
  const resources = stack.move();
  return {
    pipeline,
    note: { id: 'd1', sha256: hash('sha256', 'note') },
    video: { id: 'd1', sha256: hash('sha256', bytes) },
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}

const statuses = async (sql: postgres.Sql) =>
  (await sql`SELECT status FROM _warehouse.sync_attempts ORDER BY id`).map(
    ({ status }) => String(status),
  );

// Each row as a reader sees it, with the bytes of its file put together.
const read = async (sql: postgres.Sql) => [
  ...(await sql`
    SELECT d.id, encode(sha256(string_agg(f.bytes, ''::bytea ORDER BY f.n)), 'hex') AS sha256
    FROM marts.documents d JOIN _warehouse._elt_files f
      ON f.scope || '/' || f.name = d.ref
    GROUP BY d.id`),
];

const chunks = async (sql: postgres.Sql) =>
  (await sql`SELECT FROM _warehouse._elt_files`).length;

// Waits until the storage holds a chunk of the video beside the note.
const midway = (sql: postgres.Sql, signal: AbortSignal) =>
  waitFor(async () => assert.ok((await chunks(sql)) >= 2), { signal });

// Runs the pipeline, which stop stops, and gives how the run settled, and
// whether it did so in time after the stop.
async function stopped(pipeline: Pipeline<PostgresTable>, stop: AbortSignal) {
  let at = Number.NaN;
  stop.addEventListener('abort', () => {
    at = performance.now();
  });
  const [run] = await Promise.allSettled([pipeline.run({ signal: stop })]);
  return { run, inTime: performance.now() - at < stopLimitMs };
}

// A link of a round trip of ms.
const roundTrip = (ms: number) => [
  new Latency({ stream: 'upstream', latency: ms / 2 }),
  new Latency({ stream: 'downstream', latency: ms / 2 }),
];

// A network path that went silent: neither side gets a byte of the other, or
// learns that it is gone.
const silence = () => [
  new Vanish({ stream: 'upstream' }),
  new Vanish({ stream: 'downstream' }),
];

test('a run stopped while it saves a large file over a slow link ends within 10 s as cancelled, no reader sees a part of the file, and the next run stores all of it', async (t) => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  const reason = new Error('The host stops.');
  using links = new DisposableStack();
  // The video is 80 MB of hex text, 20 s on this uplink.
  await using documents = await videoImport(database, () => {
    links.use(database.link(new Uplink(4_000_000), ...roundTrip(400)));
  });

  const [ended] = await Promise.all([
    stopped(documents.pipeline, stop.signal),
    midway(database.sql, t.signal).then(() => stop.abort(reason)),
  ]);
  const between = {
    attempts: await statuses(database.sql),
    read: await read(database.sql),
  };
  links.dispose();
  await documents.pipeline.run();

  assert.deepEqual(ended, {
    run: { status: 'rejected', reason },
    inTime: true,
  });
  assert.deepEqual(between, {
    attempts: ['succeeded', 'cancelled'],
    read: [documents.note],
  });
  assert.deepEqual(await read(database.sql), [documents.video]);
  // The note, which the history of the row names, and the 10 of the video.
  assert.equal(await chunks(database.sql), 11);
});

test('a run stopped while it saves a large file over a link that went silent ends within 10 s, and the next run over the restored link records the stopped one as failed and stores all of the file', async (t) => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  using links = new DisposableStack();
  await using documents = await videoImport(database, () => {
    links.use(database.link(new Uplink(4_000_000)));
  });

  const [ended] = await Promise.all([
    stopped(documents.pipeline, stop.signal),
    midway(database.sql, t.signal).then(() => {
      links.use(database.link(...silence()));
      stop.abort(new Error('The host stops.'));
    }),
  ]);
  const between = {
    attempts: await statuses(database.sql),
    read: await read(database.sql),
  };
  links.dispose();
  await documents.pipeline.run();

  assert.equal(ended.inTime, true);
  assert.equal(ended.run.status, 'rejected');
  assert.deepEqual(between, {
    attempts: ['succeeded', 'running'],
    read: [documents.note],
  });
  assert.deepEqual(await statuses(database.sql), [
    'succeeded',
    'failed',
    'succeeded',
  ]);
  assert.deepEqual(await read(database.sql), [documents.video]);
  assert.equal(await chunks(database.sql), 11);
});

test('a run stopped while 100 streams are open ends within 10 s as cancelled over a link with a round trip of 0.2 s, and leaves no stage', async () => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  const reason = new Error('The host stops.');
  using links = new DisposableStack();
  let interrupt = () => {
    links.use(database.link(...roundTrip(200)));
    stop.abort(reason);
  };
  const streams = Array.from({ length: 100 }, (_, n) => stream(`stream_${n}`));
  const destination = new PostgresDestination({ url: database.proxied });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.proxied }),
    connections: [
      new Connection({
        name: 'rows',
        source: new Rows(streams, async function* ({ name }) {
          interrupt();
          interrupt = () => {};
          yield { stream: name, data: { id: 'r1' } };
        }),
        destination,
        steps: streams.map(
          (stream) => new Copy(stream, destination.table(stream.name)),
        ),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const ended = await stopped(pipeline, stop.signal);

  assert.deepEqual(ended, {
    run: { status: 'rejected', reason },
    inTime: true,
  });
  assert.deepEqual(await statuses(database.sql), ['cancelled']);
  assert.deepEqual(
    [
      ...(await database.sql`
        SELECT relname FROM pg_class WHERE relpersistence = 't' AND relkind = 'r'`),
    ],
    [],
  );
});

const length = {
  length: { type: 'integer', description: 'The length of the id.' },
} as const;

// The length of each id. Calls computing before it computes a batch.
class Length extends UniformRule<string, typeof length, readonly ['id']> {
  override readonly key = { name: 'id', description: 'Row id.' };
  override readonly output = length;
  override readonly batch = 1;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;
  readonly #computing: () => void;

  constructor(computing: () => void) {
    super();
    this.#computing = computing;
  }

  override read({ id }: LoadedRow<'id'>) {
    return typeof id === 'string' ? { key: id, input: id } : null;
  }

  override async madeBy() {
    return 'length-1';
  }

  override async compute(
    ids: readonly string[],
  ): Promise<readonly RuleResult<{ readonly length: number }>[]> {
    this.#computing();
    return ids.map((id) => ({ value: { length: id.length } }));
  }
}

test('a run stopped while a computed dataset runs its rule over a link that went silent ends within 10 s', async () => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  using links = new DisposableStack();
  const rows = stream('rows');
  const destination = new PostgresDestination({ url: database.proxied });
  const target = destination.table('rows');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.proxied }),
    connections: [
      new Connection({
        name: 'rows',
        source: new Rows([rows], async function* () {
          yield { stream: 'rows', data: { id: 'r1' } };
        }),
        destination,
        steps: [new Copy(rows, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'lengths',
        description: 'The length of the id of each row.',
        from: [target],
        compute: new Length(() => {
          links.use(database.link(...silence()));
          stop.abort(new Error('The host stops.'));
        }),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  const ended = await stopped(pipeline, stop.signal);

  assert.equal(ended.inTime, true);
});
