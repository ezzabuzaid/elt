import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';

import { Latch, SemaphoreSlim } from '@zukhruf/async';
import { Proxy, Timeout, type Toxic, type ToxicStub } from '@zukhruf/chaos';
import { Server, TcpEndpoint } from '@zukhruf/net';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  Gauge,
  Pipeline,
  Source,
  Stream,
  type Upstream,
  type WatchEvent,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

// The test server: databases of it where the host applied the warehouse
// declaration, and empty ones of it.
const server = new Postgres({ environment: process.env });
const databases = warehouseDatabases(server);

const notes = new Stream({
  name: 'notes',
  jsonSchema: {
    type: 'object',
    description: 'A note.',
    properties: { id: { type: 'string', description: 'Note id.' } },
  },
  supportedSyncModes: ['full_refresh'],
});

// The version of the upstream, which a check reads.
class Version extends Gauge<number> {
  readonly #read: () => number;

  constructor(read: () => number) {
    super();
    this.#read = read;
  }

  protected async read(): Promise<number> {
    return this.#read();
  }
}

// Notes that the test changes by setting ids and moving version. A check
// reads the version every 100 ms.
class Notes extends Source {
  readonly identity = 'notes';
  protected readonly catalog = new Catalog([notes]);
  ids: readonly string[] = ['n1'];
  version = 0;

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [
      {
        gauge: new Version(() => this.version),
        streams,
        interval: 100,
        timeout: 1000,
      },
    ];
  }

  protected override async *extract() {
    for (const id of this.ids) yield { stream: notes.name, data: { id } };
  }
}

// A link that went dark: each byte from the client is dropped, so a new
// connection gets no answer. Tells when a client gave up on a connection
// while the link was dark.
class Dark implements Toxic {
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

// The URL of database through the hop of a proxy, with a connect timeout of
// one second in place of postgres.js's 30.
function through(
  database: { readonly connectionString: string },
  hop: { readonly address: string; readonly port: number },
): string {
  const url = new URL(database.connectionString);
  url.hostname = hop.address;
  url.port = String(hop.port);
  url.searchParams.set('connect_timeout', '1');
  return url.href;
}

function notesPipeline(
  source: Notes,
  urls: { readonly destination: string; readonly history: string },
) {
  const destination = new PostgresDestination({ url: urls.destination });
  return new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url: urls.history }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(notes, destination.table('notes'))],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
}

// Each copy of a watched pass: its stream, its count, and the failure type
// of each failure.
const outcomes = (
  event: IteratorResult<WatchEvent<PostgresTable>, undefined>,
) =>
  event.value?.kind === 'pass'
    ? event.value.outcomes.map(({ copy, count, failures }) => [
        copy.from.name,
        count,
        failures.map(({ failureType }) => failureType),
      ])
    : event.value;

test('under a watch, a pass whose sync history cannot be reached fails alone as a transient failure, and its retry loads the change once the link is back', async (t) => {
  await using database = await databases.database();
  await using proxy = new Proxy(
    { host: database.host, port: database.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const url = through(database, hop.address);
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const source = new Notes();
  const pipeline = notesPipeline(source, { destination: url, history: url });
  const controller = new AbortController();
  const watching = pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  try {
    const first = await watching.next();
    const dark = proxy.add(new Timeout({ stream: 'upstream', timeout: 0 }));
    source.ids = ['n1', 'n2'];
    source.version = 1;
    const failed = await watching.next();
    dark[Symbol.dispose]();
    const retried = await watching.next();

    assert.deepEqual(outcomes(first), [['notes', 1, []]]);
    assert.deepEqual(outcomes(failed), [['notes', 0, ['transient']]]);
    assert.ok(!failed.done);
    assert.match(
      String(
        failed.value.kind === 'pass' &&
          failed.value.outcomes[0]?.failures[0]?.error,
      ),
      /CONNECT_TIMEOUT/,
    );
    assert.deepEqual(outcomes(retried), [['notes', 2, []]]);
    assert.deepEqual(
      [...(await sql`SELECT id FROM _warehouse.raw_notes ORDER BY id`)],
      [{ id: 'n1' }, { id: 'n2' }],
    );
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('under a watch, a check whose sync history cannot be reached is skipped, and the watch loads the next change once the link is back', async (t) => {
  await using database = await databases.database();
  await using proxy = new Proxy(
    { host: database.host, port: database.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  const url = through(database, hop.address);
  const source = new Notes();
  const pipeline = notesPipeline(source, { destination: url, history: url });
  const controller = new AbortController();
  const watching = pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  try {
    const first = await watching.next();
    // The stream is unchanged, so the next check is the first that the
    // history records, and it meets the dark link.
    const gaveUp = new Latch();
    const dark = proxy.add(new Dark(() => gaveUp.open()));
    await gaveUp.wait();
    dark[Symbol.dispose]();
    source.ids = ['n1', 'n2'];
    source.version = 1;
    const changed = await watching.next();

    assert.deepEqual(outcomes(first), [['notes', 1, []]]);
    assert.deepEqual(outcomes(changed), [['notes', 2, []]]);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('under a watch, a sync history whose role may no longer record a pass stops the watch with its own error', async (t) => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(database.connectionString, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  // Roles belong to the whole server, which other tests share.
  const role = `history_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await sql.unsafe(`
    CREATE ROLE ${role} LOGIN PASSWORD '${password}';
    GRANT USAGE ON SCHEMA _warehouse, marts TO ${role};
    GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA _warehouse TO ${role};
    GRANT USAGE ON ALL SEQUENCES IN SCHEMA _warehouse TO ${role};`);
  clients.defer(async () => {
    await sql.unsafe(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
  });
  const history = new URL(database.connectionString);
  history.username = role;
  history.password = password;
  const source = new Notes();
  const pipeline = notesPipeline(source, {
    destination: database.connectionString,
    history: history.href,
  });
  const controller = new AbortController();
  const watching = pipeline.watch({
    signal: AbortSignal.any([controller.signal, t.signal]),
  });
  try {
    const first = await watching.next();
    await sql.unsafe(`REVOKE INSERT ON _warehouse.sync_attempts FROM ${role}`);
    source.version = 1;
    const error = await watching.next().then(
      () => assert.fail('the watch went on'),
      (error: unknown) => error,
    );

    assert.deepEqual(outcomes(first), [['notes', 1, []]]);
    assert.ok(error instanceof postgres.PostgresError, String(error));
    assert.equal(error.code, '42501');
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});

test('the Postgres sync history calls a store without its declaration or without a table of it config, and a server it cannot reach transient', async () => {
  await using applied = await databases.database();
  await using unapplied = await server.database();
  await using proxy = new Proxy(
    { host: applied.host, port: applied.port },
    { clock: globalThis },
  );
  await using hop = await new Server(proxy.forward, {
    allowHalfOpen: true,
  }).serve(new TcpEndpoint());
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(applied.connectionString, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({
    url: applied.connectionString,
  });
  const connection = new Connection({
    name: 'notes',
    source: new Notes(),
    destination,
    steps: [new Copy(notes, destination.table('notes'))],
  });
  // What the history threw, as the history types it.
  const typed = async (
    url: string,
    attempt: (history: PostgresSyncHistory) => Promise<unknown>,
  ) => {
    const history = new PostgresSyncHistory({ url });
    const error = await attempt(history).then(
      () => assert.fail('the history recorded it'),
      (error: unknown) => error,
    );
    return [String(error), history.failureType(error)];
  };
  await sql`DROP TABLE _warehouse.sync_attempts CASCADE`;

  const undeclared = await typed(unapplied.connectionString, (history) =>
    history.install([connection], new Date(Date.UTC(2026, 0, 1)), {
      signal: undefined,
      clock: globalThis,
    }),
  );
  const dropped = await typed(applied.connectionString, (history) =>
    history.begin(connection, [], new Date(Date.UTC(2026, 0, 1)), {
      signal: undefined,
      clock: globalThis,
    }),
  );
  using _dark = proxy.add(new Timeout({ stream: 'upstream', timeout: 0 }));
  const unreachable = await typed(through(applied, hop.address), (history) =>
    history.install([connection], new Date(Date.UTC(2026, 0, 1)), {
      signal: undefined,
      clock: globalThis,
    }),
  );

  assert.match(undeclared[0] ?? '', /^SchemaDriftError/);
  assert.match(dropped[0] ?? '', /sync_attempts" does not exist/);
  assert.match(unreachable[0] ?? '', /CONNECT_TIMEOUT/);
  assert.deepEqual(
    [undeclared[1], dropped[1], unreachable[1]],
    ['config', 'config', 'transient'],
  );
});
