import assert from 'node:assert/strict';
import { hash, randomBytes } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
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
  type ChangeSignal,
  Connection,
  Copy,
  FileContent,
  Gauge,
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

// A link that resets the connection that sends the second chunk of a file, one
// time.
class ResetInFile implements Toxic {
  readonly stream = 'upstream';
  #chunks = 0;

  async pipe(chunks: AsyncIterable<Buffer>, stub: ToxicStub): Promise<void> {
    for await (const chunk of chunks) {
      // Each chunk of a file goes under its pending name.
      if (chunk.includes('.pending-') && ++this.#chunks === 2) stub.reset();
      else await stub.write(chunk);
    }
  }
}

// A link that goes silent, for each connection, at the first bytes that hold
// text, when the host stops too: the server gets nothing more, and no side
// learns that the other is gone. closed opens once the client closed such a
// connection.
class SilentAtStop implements Toxic {
  readonly stream = 'upstream';
  readonly closed = new Latch();
  readonly #text: string;
  readonly #stop: AbortController;

  constructor(text: string, stop: AbortController) {
    this.#text = text;
    this.#stop = stop;
  }

  async pipe(chunks: AsyncIterable<Buffer>, stub: ToxicStub): Promise<void> {
    for await (const chunk of chunks) {
      if (chunk.includes(this.#text)) this.#stop.abort();
      if (!this.#stop.signal.aborted) await stub.write(chunk);
    }
    if (this.#stop.signal.aborted) this.closed.open();
  }
}

// A link that holds each answer of the server until released opens.
class HeldAnswers implements Toxic {
  readonly stream = 'downstream';
  readonly #released: Latch;

  constructor(released: Latch) {
    this.#released = released;
  }

  async pipe(chunks: AsyncIterable<Buffer>, stub: ToxicStub): Promise<void> {
    for await (const chunk of chunks) {
      await this.#released.wait();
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
    url: database.connectionString,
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

// An upstream that never changes.
class Unchanged extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// Gives the messages of each stream that a test sets. A check of a watch reads
// its gauge every 100 ms.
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

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Unchanged(), streams, interval: 100, timeout: 1000 }];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override extract({ stream }: { stream: Stream }) {
    return this.#messages(stream);
  }
}

// A pipeline that replaces the one row of the table name, whose file, which
// next gives for each read, it stores in files, a storage of destination.
function fileImport(
  database: Awaited<ReturnType<typeof linkedDatabase>>,
  name: string,
  {
    destination,
    files,
    next,
  }: {
    readonly destination: PostgresDestination;
    readonly files: ReturnType<PostgresDestination['files']>;
    readonly next: () => string;
  },
) {
  const rows = stream(name);
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.proxied }),
    connections: [
      new Connection({
        name,
        source: new Rows([rows], async function* () {
          yield { stream: name, data: { id: 'd1' }, file: next() };
        }),
        destination,
        steps: [
          new Copy(
            rows,
            destination.table(name, (c) => [
              c.text('id'),
              c.text('ref').from(rows.file.store(files)),
            ]),
            { syncMode: 'full_refresh', destinationSyncMode: 'overwrite' },
          ),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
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
  const destination = new PostgresDestination({ url: database.proxied });
  const files = stack.use(destination.files());
  const pipeline = fileImport(database, 'documents', {
    destination,
    files,
    next: () => reads.shift()?.() ?? video,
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

// Each row of table as a reader sees it, with the bytes of its file put
// together.
const read = async (sql: postgres.Sql, table = 'documents') => [
  ...(await sql`
    SELECT d.id, encode(sha256(string_agg(f.bytes, ''::bytea ORDER BY f.n)), 'hex') AS sha256
    FROM marts.${sql(table)} d JOIN _warehouse._elt_files f
      ON f.scope || '/' || f.name = d.ref
    GROUP BY d.id`),
];

const chunks = async (sql: postgres.Sql) =>
  (await sql`SELECT FROM _warehouse._elt_files`).length;

// Waits until the storage holds a chunk of the video beside the note.
const midway = (sql: postgres.Sql, signal: AbortSignal) =>
  waitFor(async () => assert.ok((await chunks(sql)) >= 2), { signal });

// Runs work, which stop stops, and gives how it settled, and whether it did so
// in time after the stop.
async function stopped(stop: AbortSignal, work: () => Promise<unknown>) {
  let at = Number.NaN;
  stop.addEventListener('abort', () => {
    at = performance.now();
  });
  const [run] = await Promise.allSettled([work()]);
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
    stopped(stop.signal, () => documents.pipeline.run({ signal: stop.signal })),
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
    stopped(stop.signal, () => documents.pipeline.run({ signal: stop.signal })),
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

  const ended = await stopped(stop.signal, () =>
    pipeline.run({ signal: stop.signal }),
  );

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

  const ended = await stopped(stop.signal, () =>
    pipeline.run({ signal: stop.signal }),
  );

  assert.equal(ended.inTime, true);
});

test('a run stopped while its file storage connects over a link that went silent ends within 10 s, and so does the dispose of the storage', async () => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  await using scratch = await new TemporaryFiles().directory('elt-stop-');
  const note = join(scratch.path, 'note.txt');
  await writeFile(note, 'note');
  const destination = new PostgresDestination({ url: database.proxied });
  const files = destination.files();
  const pipeline = fileImport(database, 'documents', {
    destination,
    files,
    next: () => note,
  });
  using _silent = database.link(new SilentAtStop('elt-files', stop));

  const ended = await stopped(stop.signal, async () => {
    try {
      await pipeline.run({ signal: stop.signal });
    } finally {
      await files[Symbol.asyncDispose]();
    }
  });

  assert.equal(ended.inTime, true);
});

test('a run and a watch that start over a link that is silent end within 10 s after their stop, the run with its reason, and record no attempt', async () => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  await using scratch = await new TemporaryFiles().directory('elt-stop-');
  const note = join(scratch.path, 'note.txt');
  await writeFile(note, 'note');
  const destination = new PostgresDestination({ url: database.proxied });
  await using files = destination.files();
  const pipeline = (name: string) =>
    fileImport(database, name, { destination, files, next: () => note });
  using _silent = database.link(new SilentAtStop('elt-sync-history', stop));

  const ended = await Promise.all([
    stopped(stop.signal, () => pipeline('ran').run({ signal: stop.signal })),
    stopped(stop.signal, () =>
      Array.fromAsync(pipeline('watched').watch({ signal: stop.signal })),
    ),
  ]);

  const reason: unknown = stop.signal.reason;
  assert.deepEqual(ended, [
    { run: { status: 'rejected', reason }, inTime: true },
    { run: { status: 'fulfilled', value: [] }, inTime: true },
  ]);
  assert.deepEqual(await statuses(database.sql), []);
});

test('a run whose link is reset in the middle of a large file fails the copy as transient, and its next attempt stores all of the file', async () => {
  await using database = await linkedDatabase();
  using links = new DisposableStack();
  await using documents = await videoImport(database, () => {
    links.use(database.link(new ResetInFile()));
  });

  await documents.pipeline.run();

  assert.deepEqual(
    [
      ...(await database.sql`
        SELECT status, failure_type, error LIKE '%documents: write CONNECTION_CLOSED%' AS lost
        FROM _warehouse.sync_attempts ORDER BY id`),
    ],
    [
      { status: 'succeeded', failure_type: null, lost: null },
      { status: 'failed', failure_type: 'transient', lost: true },
      { status: 'succeeded', failure_type: null, lost: null },
    ],
  );
  assert.deepEqual(await read(database.sql), [documents.video]);
});

test('a run that shares its file storage with a run stopped in the middle of a file stores all of its own file', async (t) => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  const reason = new Error('The host stops.');
  await using scratch = await new TemporaryFiles().directory('elt-stop-');
  const video = join(scratch.path, 'video.mp4');
  const bytes = randomBytes(12 * 1024 * 1024);
  await writeFile(video, bytes);
  const destination = new PostgresDestination({ url: database.proxied });
  await using files = destination.files();
  const pipeline = (name: string) =>
    fileImport(database, name, { destination, files, next: () => video });
  using links = new DisposableStack();
  links.use(database.link(new Uplink(16_000_000)));

  const [ended, other] = await Promise.all([
    stopped(stop.signal, () =>
      pipeline('stopped').run({ signal: stop.signal }),
    ).finally(() => links.dispose()),
    Promise.allSettled([pipeline('other').run()]),
    waitFor(
      async () =>
        assert.equal(
          (await database.sql`SELECT DISTINCT scope FROM _warehouse._elt_files`)
            .length,
          2,
        ),
      { signal: t.signal },
    ).then(() => {
      // A chunk is 8 MB of hex text, 8 s on this uplink, so the server cannot
      // answer the cancel of the stopped save in time, and the storage closes
      // the connection that both saves share.
      links.use(database.link(new Uplink(1_000_000)));
      stop.abort(reason);
    }),
  ]);

  assert.deepEqual(ended, {
    run: { status: 'rejected', reason },
    inTime: true,
  });
  assert.deepEqual(
    other.map(({ status }) => status),
    ['fulfilled'],
  );
  assert.deepEqual(
    [
      ...(await database.sql`
        SELECT status, failure_type FROM _warehouse.sync_attempts
        WHERE connector = 'other' ORDER BY id`),
    ],
    [
      { status: 'failed', failure_type: 'transient' },
      { status: 'succeeded', failure_type: null },
    ],
  );
  assert.deepEqual(await read(database.sql, 'other'), [
    { id: 'd1', sha256: hash('sha256', bytes) },
  ]);
});

test('a watch stopped while its history records a check over a link that went silent leaves no session of the history behind 10 s after the stop', async () => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  const rows = stream('rows');
  const destination = new PostgresDestination({ url: database.proxied });
  const watching = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.proxied }),
    connections: [
      new Connection({
        name: 'rows',
        source: new Rows([rows], async function* () {
          yield { stream: 'rows', data: { id: 'r1' } };
        }),
        destination,
        steps: [new Copy(rows, destination.table('rows'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).watch({ signal: stop.signal });
  await watching.next();
  // The stream is unchanged, so the next session of the history records the
  // first check.
  const link = new SilentAtStop('elt-sync-history', stop);
  using _silent = database.link(link);

  const ended = await stopped(stop.signal, async () => {
    await watching.next();
    await link.closed.wait();
  });

  assert.deepEqual(ended, {
    run: { status: 'fulfilled', value: undefined },
    inTime: true,
  });
});

test('a save whose statement the cancel of a stopped save hits, on the session that both share, stores its file', async (t) => {
  await using database = await linkedDatabase();
  const stop = new AbortController();
  await using scratch = await new TemporaryFiles().directory('elt-stop-');
  const content = async (text: string) => {
    const path = join(scratch.path, `${text}.txt`);
    await writeFile(path, text);
    return new FileContent(path);
  };
  const destination = new PostgresDestination({ url: database.proxied });
  await using files = destination.files();
  // The session prepares the insert, so it sends the next ones with no wait.
  await files.save('notes', await content('first'), t.signal);
  const [stoppedNote, note] = [await content('stopped'), await content('note')];
  // A transaction holds the key of the note, so the insert of it waits at the
  // server until the cancel comes.
  await using clients = new AsyncDisposableStack();
  const holder = clients.adopt(
    postgres(database.url, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  using held = await holder.reserve();
  await held`BEGIN`;
  await held`
    INSERT INTO _warehouse._elt_files (scope, name, n, bytes)
    VALUES (${hash('sha256', 'notes')}, ${`${hash('sha256', 'note')}.txt`}, 0, '')`;
  const waiting = async () =>
    (
      await database.sql`
        SELECT FROM pg_stat_activity WHERE datname = current_database()
          AND application_name = 'elt-files' AND wait_event_type = 'Lock'`
    ).length;
  const released = new Latch();
  using _held = database.link(new HeldAnswers(released));

  const saves = Promise.allSettled([
    files.save('notes', stoppedNote, stop.signal),
    // Behind the insert that the stop cancels, which the server has done.
    waitFor(async () => assert.equal(await chunks(database.sql), 2), {
      signal: t.signal,
    }).then(() => files.save('notes', note, t.signal)),
  ]);
  await waitFor(async () => assert.equal(await waiting(), 1), {
    signal: t.signal,
  });
  stop.abort(new Error('The host stops.'));
  await waitFor(async () => assert.equal(await waiting(), 0), {
    signal: t.signal,
  });
  released.open();
  await held`ROLLBACK`;
  const [, saved] = await saves;

  assert.deepEqual(saved, {
    status: 'fulfilled',
    value: `${hash('sha256', 'notes')}/${hash('sha256', 'note')}.txt`,
  });
  assert.equal(
    Buffer.from(await files.head(saved.value, 10)).toString(),
    'note',
  );
});

test('a run removes a chunk that the server committed after the run before it removed the rest of its stopped file', async () => {
  await using database = await linkedDatabase();
  await using scratch = await new TemporaryFiles().directory('elt-stop-');
  const note = join(scratch.path, 'note.txt');
  await writeFile(note, 'note');
  const destination = new PostgresDestination({ url: database.proxied });
  await using files = destination.files();
  const pipeline = fileImport(database, 'documents', {
    destination,
    files,
    next: () => note,
  });
  await pipeline.run();
  // What such a chunk leaves: a row of the pending file with no chunk 0.
  await database.sql`
    INSERT INTO _warehouse._elt_files (scope, name, n, bytes)
    SELECT scope, '.pending-late', 2, bytes FROM _warehouse._elt_files`;

  await pipeline.run();

  assert.equal(await chunks(database.sql), 1);
  assert.deepEqual(await read(database.sql), [
    { id: 'd1', sha256: hash('sha256', 'note') },
  ]);
});
