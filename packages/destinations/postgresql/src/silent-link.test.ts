import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { Proxy, type Toxic, type ToxicStub } from '@zukhruf/chaos';
import { Server, TcpEndpoint } from '@zukhruf/net';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type RuleResult,
  UniformRule,
  type WatchEvent,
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

// A network path that went silent, as when the client's machine moves to
// another network: each byte from the client is dropped, and neither side
// learns that the other is gone. Tells when the client gave up a connection.
// A copy of Dark in history-outage.test.ts, which names a link that went
// dark before a connection was made; change both.
class Silence implements Toxic {
  readonly stream = 'upstream';
  readonly #gaveUp: () => void;

  constructor(gaveUp: () => void) {
    this.#gaveUp = gaveUp;
  }

  async pipe(
    chunks: AsyncIterable<Buffer>,
    { signal }: ToxicStub,
  ): Promise<void> {
    try {
      await Array.fromAsync(chunks);
    } finally {
      if (!signal.aborted) this.#gaveUp();
    }
  }
}

// A database, a proxy in front of it that the test can silence, and the
// database's own session for the test. The URL through the proxy names a
// statement limit of 2 s, as a host can (postgres.js reads query_timeout from
// the URL), so the test does not wait the 120 s of the destination; and a
// connect timeout of 1 s for a connection made while the link is silent.
async function silentDatabase() {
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
  proxied.searchParams.set('query_timeout', '2');
  proxied.searchParams.set('connect_timeout', '1');
  const resources = stack.move();
  return {
    url: database.connectionString,
    proxied: proxied.href,
    sql,
    // Silences the link of each connection through the proxy, open or new,
    // until the returned disposal, and resolves gaveUp once the client gave
    // up one of them.
    silence(gaveUp: () => void) {
      return proxy.add(new Silence(gaveUp));
    },
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}

// Each copy of a watched pass: its stream, its count, and each failure type
// and code that its failures have. Each statement of the copy that met the
// silent link fails on its own, so a copy has one failure or more.
const outcomes = (
  event: IteratorResult<WatchEvent<PostgresTable>, undefined>,
) =>
  event.value?.kind === 'pass'
    ? event.value.outcomes.map(({ copy, count, failures }) => [
        copy.from.name,
        count,
        [
          ...new Set(
            failures.map(
              ({ failureType, error }) =>
                `${failureType} ${Error.isError(error) && 'code' in error ? String(error.code) : String(error)}`,
            ),
          ),
        ],
      ])
    : event.value;

test('under a watch, a pass whose link goes silent mid-load fails as transient once its statements run out of the statement limit, and the next pass over the restored link loads the change', async (t) => {
  await using database = await silentDatabase();
  let ids = ['n1'];
  // Called after each row of a pass.
  let midway = () => {};
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        async *snapshot() {
          for (const id of ids) {
            yield { id };
            midway();
          }
        },
      },
    },
  });
  const destination = new PostgresDestination({ url: database.proxied });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.url }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const watching = pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  using silences = new DisposableStack();
  try {
    const first = await watching.next();
    midway = () => {
      midway = () => {};
      silences.use(database.silence(() => {}));
    };
    ids = ['n1', 'n2'];
    source.changed(source.streams.notes);
    const failed = await watching.next();
    silences.dispose();
    const retried = await watching.next();

    assert.deepEqual(outcomes(first), [['notes', 1, []]]);
    assert.deepEqual(outcomes(failed), [
      ['notes', 0, ['transient QUERY_TIMEOUT']],
    ]);
    assert.deepEqual(outcomes(retried), [['notes', 2, []]]);
    assert.deepEqual(
      [
        ...(await database.sql`
          SELECT status, failure_type FROM _warehouse.sync_attempts ORDER BY id`),
      ],
      [
        { status: 'succeeded', failure_type: null },
        { status: 'failed', failure_type: 'transient' },
        { status: 'succeeded', failure_type: null },
      ],
    );
    assert.deepEqual(
      [
        ...(await database.sql`SELECT id FROM _warehouse.raw_notes ORDER BY id`),
      ],
      [{ id: 'n1' }, { id: 'n2' }],
    );
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

// A clock on which each wait of 5 s or more, as each wait for a retry is, takes
// no real time: its timer fires at once and moves performance.now() by its
// length. Each shorter timer runs on globalThis and does not move it.
function skippingClock() {
  let monotonic = 0;
  return {
    Date: globalThis.Date,
    performance: { now: () => monotonic },
    setTimeout: (callback: () => void, ms: number) =>
      ms < 5_000
        ? globalThis.setTimeout(callback, ms)
        : globalThis.setTimeout(() => {
            monotonic += ms;
            callback();
          }, 0),
    clearTimeout: globalThis.clearTimeout,
  };
}

test('under a watch, a pass whose link goes silent mid-load, and stays silent for more than 5 tries, keeps running in the history until the first try over the restored link, which records it as failed and loads the change with no new one', async (t) => {
  await using database = await silentDatabase();
  let ids = ['n1'];
  let reads = 0;
  // Called after each row of a pass.
  let midway = () => {};
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        async *snapshot() {
          reads += 1;
          for (const id of ids) {
            yield { id };
            midway();
          }
        },
      },
    },
  });
  const destination = new PostgresDestination({ url: database.proxied });
  const pipeline = new Pipeline({
    clock: skippingClock(),
    history: new PostgresSyncHistory({ url: database.proxied }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const attempts = async () => [
    ...(await database.sql`
      SELECT status, failure_type, completed_at IS NULL AS open
      FROM _warehouse.sync_attempts ORDER BY id`),
  ];
  const controller = new AbortController();
  const watching = pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  using silences = new DisposableStack();
  try {
    const first = await watching.next();
    midway = () => {
      midway = () => {};
      silences.use(database.silence(() => {}));
    };
    ids = ['n1', 'n2'];
    source.changed(source.streams.notes);
    const lost = await watching.next();
    const away = [];
    for (let tries = 0; tries < 5; tries += 1)
      away.push(outcomes(await watching.next()));
    const during = { reads, attempts: await attempts() };
    silences.dispose();
    const loaded = await watching.next();

    assert.deepEqual(outcomes(first), [['notes', 1, []]]);
    assert.deepEqual(outcomes(lost), [
      ['notes', 0, ['transient QUERY_TIMEOUT']],
    ]);
    assert.deepEqual(
      away,
      Array.from({ length: 5 }, () => [
        ['notes', 0, ['transient CONNECT_TIMEOUT']],
      ]),
    );
    assert.deepEqual(during, {
      reads: 2,
      attempts: [
        { status: 'succeeded', failure_type: null, open: false },
        { status: 'running', failure_type: null, open: true },
      ],
    });
    assert.deepEqual(outcomes(loaded), [['notes', 2, []]]);
    assert.deepEqual(await attempts(), [
      { status: 'succeeded', failure_type: null, open: false },
      { status: 'failed', failure_type: 'system', open: false },
      { status: 'succeeded', failure_type: null, open: false },
    ]);
    assert.deepEqual(
      [
        ...(await database.sql`SELECT id FROM _warehouse.raw_notes ORDER BY id`),
      ],
      [{ id: 'n1' }, { id: 'n2' }],
    );
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

const size = {
  size: { type: 'integer', description: 'The length of the name.' },
} as const;

// The length of each file's name. Calls readFirst at its first read of a
// row.
class Measure extends UniformRule<string, typeof size, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The file.' };
  override readonly output = size;
  override readonly batch = 1000;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  readonly #readFirst: () => void;
  #reads = 0;

  constructor(readFirst: () => void) {
    super();
    this.#readFirst = readFirst;
  }

  override read(row: LoadedRow<'ref'>) {
    if (this.#reads++ === 0) this.#readFirst();
    return typeof row.ref === 'string'
      ? { key: row.ref, input: row.ref }
      : null;
  }

  override async madeBy() {
    return 'measure-1';
  }

  override async compute(
    refs: readonly string[],
  ): Promise<readonly RuleResult<{ readonly size: number }>[]> {
    return refs.map((ref) => ({ value: { size: ref.length } }));
  }
}

test('a run whose computed dataset reads its input over a link that goes silent between two fetches of the read fails it as transient, and tries it again once the link is back', async () => {
  await using database = await silentDatabase();
  // More than the 1000 rows of one fetch, so the read fetches twice.
  const files = Array.from({ length: 1001 }, (_, i) => ({
    id: String(i),
    ref: `${i}.txt`,
  }));
  const source = new IterableSource({
    identity: 'files',
    streams: {
      files: {
        description: 'The rows of the test.',
        jsonSchema: {
          type: 'object',
          description: 'A row naming a file.',
          properties: {
            id: { type: 'string', description: 'Row id.' },
            ref: { type: 'string', description: 'The file.' },
          },
          required: ['id', 'ref'],
        },
        primaryKey: ['id'],
        snapshot: () => files,
      },
    },
  });
  const destination = new PostgresDestination({ url: database.url });
  const target = destination.table('files');
  using silences = new DisposableStack();
  const gaveUp = new Latch();
  // The rule reads the rows of the first fetch while the second is not yet
  // sent, so the second meets the silent link.
  const measure = new Measure(() => {
    silences.use(database.silence(() => gaveUp.open()));
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.url }),
    connections: [
      new Connection({
        name: 'files',
        source,
        destination,
        steps: [new Copy(source.streams.files, target)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: new PostgresDestination({ url: database.proxied }),
        name: 'measures',
        description: 'The length of the name of each file.',
        from: [target],
        compute: measure,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });

  // The link comes back once the read gave up the silent connection, before
  // the run tries the dataset again (5 to 10 s after the failure).
  const [results] = await Promise.all([
    pipeline.run(),
    gaveUp.wait().then(() => silences.dispose()),
  ]);

  assert.deepEqual(
    results.map(({ count }) => count),
    [1001],
  );
  assert.deepEqual(
    [
      ...(await database.sql`
        SELECT count(*)::int AS measured FROM marts.measures WHERE status = 'computed'`),
    ],
    [{ measured: 1001 }],
  );
});
