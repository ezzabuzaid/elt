import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Latch, SemaphoreSlim, untilAborted } from '@zukhruf/async';
import { Proxy, ResetPeer, Timeout, type ToxicStub } from '@zukhruf/chaos';
import { Server, TcpEndpoint } from '@zukhruf/net';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  type FailureType,
  IterableSource,
  type LoadedRow,
  Pipeline,
  type RuleResult,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  PostgresDestination,
  PostgresSetupError,
  PostgresSyncHistory,
  type PostgresTable,
  View,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// Rows that each name a file.
function filesSource() {
  return new IterableSource({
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
        snapshot: () => [
          { id: '1', ref: 'a.txt' },
          { id: '2', ref: 'bb.txt' },
        ],
      },
    },
  });
}

const size = {
  size: { type: 'integer', description: 'The length of the name.' },
} as const;

// The length of each file's name. Its first compute calls started, which
// the test answers with the outage of the warehouse.
class Measure extends UniformRule<string, typeof size, readonly ['ref']> {
  override readonly key = { name: 'ref', description: 'The file.' };
  override readonly output = size;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['ref'] as const;
  readonly #started: () => void;
  #computes = 0;

  constructor(started: () => void) {
    super();
    this.#started = started;
  }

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
  ): Promise<readonly RuleResult<{ readonly size: number }>[]> {
    if (this.#computes++ === 0) this.#started();
    return refs.map((ref) => ({ value: { size: ref.length } }));
  }
}

// A database whose computed dataset writes through a proxy that the test can
// make refuse each connection, while the copies and the history reach the
// database directly.
async function outageDatabase() {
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
  proxied.searchParams.set('connect_timeout', '1');
  const started = new Latch();
  const source = filesSource();
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const target = destination.table('files');
  // Opens when the warehouse refused the dataset for the second time: the
  // pipeline asks once for the type of each failure of a dataset.
  const refusedAgain = new Latch();
  let refusals = 0;
  const refusing = new (class extends PostgresDestination {
    override failureType(error: unknown): FailureType {
      const type = super.failureType(error);
      if (type === 'transient' && ++refusals === 2) refusedAgain.open();
      return type;
    }
  })({ url: proxied.href });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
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
        into: refusing,
        name: 'measures',
        description: 'The length of the name of each file.',
        from: [target],
        compute: new Measure(() => started.open()),
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const resources = stack.move();
  return {
    pipeline,
    // Once the first compute started, the warehouse resets each connection
    // of the dataset, open or new, until it refused the first retry too, as
    // the outage of 2026-12-08 did, and then lets them through.
    async outage(signal: AbortSignal) {
      await untilAborted(started.wait(), signal);
      using _refused = proxy.add(
        new ResetPeer({ stream: 'upstream', timeout: 0 }),
      );
      await untilAborted(refusedAgain.wait(), signal);
    },
    measures: async () => [
      ...(await sql`SELECT ref, status, size::int AS size FROM marts.measures ORDER BY ref`),
    ],
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}

const measured = [
  { ref: 'a.txt', status: 'computed', size: 5 },
  { ref: 'bb.txt', status: 'computed', size: 6 },
];

test('a run whose computed dataset meets a warehouse that refuses its connections tries it again once the warehouse is back, and resolves with its rows', async (t) => {
  await using database = await outageDatabase();

  const [results] = await Promise.all([
    database.pipeline.run(),
    database.outage(t.signal),
  ]);

  assert.deepEqual(
    results.map(({ count }) => count),
    [2],
  );
  assert.deepEqual(await database.measures(), measured);
});

test('under a watch, a computed dataset that met a warehouse that refuses its connections is tried again once the warehouse is back, with no new pass', async (t) => {
  await using database = await outageDatabase();
  const controller = new AbortController();
  const events: string[] = [];
  const watching = (async () => {
    for await (const event of database.pipeline.watch({
      signal: AbortSignal.any([controller.signal, t.signal]),
    }))
      events.push(event.kind);
  })();
  try {
    await database.outage(t.signal);
    await waitFor(
      async () => assert.deepEqual(await database.measures(), measured),
      { signal: t.signal, interval: 250 },
    );
  } finally {
    controller.abort();
    await watching;
  }

  assert.deepEqual(events.toSorted(), ['pass', 'refresh']);
});

// A link that gives no answer, and how many connections were opened on it.
class Silent extends Timeout {
  connections = 0;

  constructor() {
    super({ stream: 'upstream', timeout: 0 });
  }

  override pipe(chunks: AsyncIterable<Buffer>, stub: ToxicStub): Promise<void> {
    this.connections += 1;
    return super.pipe(chunks, stub);
  }
}

// A pipeline that copies the files into a database, and three views there,
// each before the one that it reads, which reach it through a proxy that the
// test can make silent. refused hears of each failure of a view.
async function viewsBehindProxy({
  connectTimeout,
  refused,
}: {
  connectTimeout: number;
  refused: () => void;
}) {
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
  const url = new URL(database.connectionString);
  url.hostname = hop.address.address;
  url.port = String(hop.address.port);
  url.searchParams.set('connect_timeout', String(connectTimeout));
  const into = new (class extends PostgresDestination {
    override failureType(error: unknown): FailureType {
      refused();
      return super.failureType(error);
    }
  })({ url: url.href });
  const source = filesSource();
  const destination = new PostgresDestination({
    url: database.connectionString,
  });
  const reading = (name: string, from: string) =>
    new View({
      into,
      name,
      description: `The view ${name}.`,
      columns: { ref: 'The file.' },
      sql: `SELECT ref FROM ${from}`,
    });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: database.connectionString }),
    connections: [
      new Connection({
        name: 'files',
        source,
        destination,
        steps: [new Copy(source.streams.files, destination.table('files'))],
      }),
    ],
    derived: [
      reading('top', 'middle'),
      reading('middle', 'low'),
      reading('low', 'files'),
    ],
    admission: new SemaphoreSlim(1),
  });
  const resources = stack.move();
  return {
    pipeline,
    proxy,
    top: async () => [...(await sql`SELECT ref FROM marts.top ORDER BY ref`)],
    [Symbol.asyncDispose]: () => resources.disposeAsync(),
  };
}

test('while the database of three views gives no answer, one question waits for it beside their three refreshes, and once it answers they refresh in the order of what they read', async () => {
  const silent = new Silent();
  // Aborts once each view failed, so the run does not wait for its retries.
  const stop = new AbortController();
  let failures = 0;
  let opened = 0;
  await using views = await viewsBehindProxy({
    connectTimeout: 1,
    refused: () => {
      if (++failures !== 3) return;
      opened = silent.connections;
      stop.abort();
    },
  });

  {
    using _silent = views.proxy.add(silent);
    await assert.rejects(views.pipeline.run({ signal: stop.signal }), {
      name: 'DerivedDatasetsError',
    });
  }
  await views.pipeline.run();

  assert.equal(opened, 4);
  assert.deepEqual(await views.top(), [{ ref: 'a.txt' }, { ref: 'bb.txt' }]);
});

test('a run stopped while the question of a view waits for a database that gives no answer settles before the connection times out', async (t) => {
  const silent = new Silent();
  await using views = await viewsBehindProxy({
    connectTimeout: 3600,
    refused: () => assert.fail('a refresh failed'),
  });
  using _silent = views.proxy.add(silent);
  const controller = new AbortController();
  const running = views.pipeline.run({ signal: controller.signal });
  await waitFor(async () => assert.equal(silent.connections, 1), {
    signal: t.signal,
  });

  controller.abort();
  const results = await untilAborted(running, t.signal);

  assert.deepEqual(
    results.map(({ count }) => count),
    [2],
  );
});

// A pipeline that copies the files into the database of url, with one
// derived dataset of into. The pipeline waits on its clock before it tries a
// failed dataset again, so a run in which no timer of its clock fired tried
// the dataset once, however long the machine took. A timer that is cleared
// before it fires, as the limit of the discovery at the start of the run
// (elt ADR 0048) and the statement limit of each cursor fetch (ADR 0019)
// are, is no wait.
async function failingRun(
  url: string,
  derived: (
    destination: PostgresDestination,
    files: PostgresTable,
  ) => ComputedDataset<string> | View,
) {
  const source = filesSource();
  const destination = new PostgresDestination({ url });
  const target = destination.table('files');
  let fired = 0;
  const pipeline = new Pipeline({
    clock: {
      setTimeout(callback: () => void, ms: number) {
        return globalThis.setTimeout(() => {
          fired++;
          callback();
        }, ms);
      },
      clearTimeout: globalThis.clearTimeout,
      performance,
      Date,
    },
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'files',
        source,
        destination,
        steps: [new Copy(source.streams.files, target)],
      }),
    ],
    derived: [derived(destination, target)],
    admission: new SemaphoreSlim(1),
  });
  const error = await pipeline.run().then(
    () => assert.fail('the dataset reported no failure'),
    (error: unknown) => error,
  );
  assert.ok(error instanceof DerivedDatasetError, String(error));
  return {
    cause: error.cause,
    failureType: destination.failureType(error.cause),
    tried: fired === 0 ? 'once' : 'again',
  };
}

test('a run whose dataset fails for a config or a system reason rejects at once, since only a person or a fix of the code heals it', async () => {
  await using database = await databases.database();
  const url = database.connectionString;

  const config = await failingRun(
    url,
    (_, files) =>
      new ComputedDataset({
        into: new PostgresDestination({ url, createExtension: false }),
        name: 'vectors',
        description: 'A vector of each file.',
        from: [files],
        compute: new (class extends UniformRule<
          string,
          {
            readonly vector: {
              readonly type: 'vector';
              readonly dimensions: 3;
              readonly description: string;
            };
          },
          readonly ['ref']
        > {
          override readonly key = { name: 'ref', description: 'The file.' };
          override readonly output = {
            vector: {
              type: 'vector',
              dimensions: 3,
              description: 'The file as a vector.',
            },
          } as const;
          override readonly batch = 10;
          override readonly concurrency = 1;
          override readonly reads = ['ref'] as const;
          override read(row: LoadedRow<'ref'>) {
            return typeof row.ref === 'string'
              ? { key: row.ref, input: row.ref }
              : null;
          }
          override async madeBy() {
            return 'vectors-1';
          }
          override async compute(refs: readonly string[]) {
            return refs.map(() => ({ value: {} }));
          }
        })(),
      }),
  );
  const system = await failingRun(
    url,
    (destination) =>
      new View({
        into: destination,
        name: 'file_count',
        description: 'How many files there are.',
        columns: { n: 'The number of files.' },
        sql: 'SELECT count(*)::int AS n FROM filez',
      }),
  );

  assert.ok(config.cause instanceof PostgresSetupError, String(config.cause));
  assert.match(String(system.cause), /relation "filez" does not exist/);
  assert.deepEqual(
    [config.failureType, config.tried, system.failureType, system.tried],
    ['config', 'once', 'system', 'once'],
  );
});
