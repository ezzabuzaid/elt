import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
  postgresSession,
  readPassStatus,
  warehouse,
} from './index.ts';
import { heldStep } from './testing/held-step.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

// The test server: databases of it where the host applied the warehouse
// declaration, and empty ones of it for a test whose host applies none or
// applies with a role of its own.
const server = new Postgres({ environment: process.env });
const databases = warehouseDatabases(server);

class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// A step of a read: a message, a wait the test ends, or a failure.
type Step = SourceMessage | (() => Promise<void>);

// Reads the steps a test scripts for each stream, keyed by the stream's name.
class Scripted extends Source {
  readonly identity = 'scripted';
  protected readonly catalog: Catalog;
  readonly #steps: Readonly<Record<string, readonly Step[]>>;

  constructor(
    streams: readonly Stream[],
    steps: Readonly<Record<string, readonly Step[]>>,
  ) {
    super();
    this.catalog = new Catalog(streams);
    this.#steps = steps;
  }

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
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(configuration: CopyConfiguration) {
    for (const step of this.#steps[configuration.stream.name] ?? [])
      if (typeof step === 'function') await step();
      else yield step;
  }
}

const records = (name: string) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      description: 'Records.',
      properties: { id: { type: 'string', description: 'Record id.' } },
    },
    supportedSyncModes: ['full_refresh'],
  });

const record = (stream: string, id: string) => ({ stream, data: { id } });

// One connection that copies each stream into a table of its own.
function connection(
  url: string,
  name: string,
  steps: Readonly<Record<string, readonly Step[]>>,
) {
  const streams = Object.keys(steps).map(records);
  const destination = new PostgresDestination({ url });
  return new Connection({
    name,
    source: new Scripted(streams, steps),
    destination,
    steps: streams.map(
      (stream) => new Copy(stream, destination.table(`${name}_${stream.name}`)),
    ),
  });
}

const run = (url: string, ...connections: Connection<PostgresTable>[]) =>
  new Pipeline({
    clock: globalThis,
    connections,
    history: new PostgresSyncHistory({ url }),
    admission: new SemaphoreSlim(connections.length),
  }).run();

function client(url: string, stack: AsyncDisposableStack): postgres.Sql {
  return stack.use(postgres(url, { max: 1, onnotice: () => {} }));
}

const broken = (message: string) => async () => {
  throw new Error(message);
};

test('readPassStatus of a database that no history recorded reads no pass and no streams', async () => {
  await using database = await databases.database();

  const status = await readPassStatus(database.connectionString);

  assert.deepEqual(status, { pass: null, streams: [] });
});

test('readPassStatus reads a running pass as running, and its streams as running', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const wait = heldStep();
  const passing = run(
    url,
    connection(url, 'notes', { notes: [wait.step, record('notes', 'n1')] }),
  );
  await wait.reached;

  const during = await readPassStatus(url);
  wait.release();
  await passing;

  assert.equal(during.pass?.state, 'running');
  assert.equal(during.pass.completedAt, null);
  assert.deepEqual(
    during.streams.map(({ stream, state, error }) => [stream, state, error]),
    [['notes', 'running', null]],
  );
});

test('readPassStatus reads the latest passes of several connections as one pass, and each stream with the errors of its latest attempt, which a later attempt that loads it clears', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const notes = connection(url, 'notes', {
    inbox: [record('inbox', 'n0')],
    notes: [record('notes', 'n1')],
  });
  await assert.rejects(
    run(
      url,
      notes,
      connection(url, 'mail', {
        inbox: [broken('The inbox broke')],
        sent: [record('sent', 's1')],
      }),
    ),
    PipelineError,
  );

  const failed = await readPassStatus(url);
  const [times] = await sql<{ started: Date; completed: Date }[]>`
    SELECT min(started_at) AS started, max(completed_at) AS completed
    FROM marts.sync_attempts`;
  await run(
    url,
    connection(url, 'mail', {
      inbox: [record('inbox', 'i1')],
      sent: [record('sent', 's1')],
    }),
  );
  const loaded = await readPassStatus(url);

  assert.deepEqual(
    { ...failed.pass, currentAsOf: undefined },
    {
      state: 'partial',
      startedAt: times?.started.toISOString(),
      completedAt: times?.completed.toISOString(),
      lastSucceededAt: null,
      currentAsOf: undefined,
      error:
        'The following copies did not load completely: inbox: The inbox broke',
      failureType: 'system',
    },
  );
  assert.deepEqual(
    failed.streams.map(
      ({ lastCompletedAt, lastSucceededAt, currency, ...outcome }) => ({
        ...outcome,
        loaded: lastSucceededAt !== null,
      }),
    ),
    [
      {
        connection: 'mail',
        stream: 'inbox',
        state: 'failed',
        error: 'The inbox broke',
        loaded: false,
      },
      {
        connection: 'notes',
        stream: 'inbox',
        state: 'succeeded',
        error: null,
        loaded: true,
      },
      {
        connection: 'notes',
        stream: 'notes',
        state: 'succeeded',
        error: null,
        loaded: true,
      },
      {
        connection: 'mail',
        stream: 'sent',
        state: 'succeeded',
        error: null,
        loaded: true,
      },
    ],
  );
  assert.equal(loaded.pass?.state, 'succeeded');
  assert.equal(loaded.pass.error, null);
  assert.deepEqual(
    loaded.streams.map(({ stream, state, error }) => [stream, state, error]),
    [
      ['inbox', 'succeeded', null],
      ['inbox', 'succeeded', null],
      ['notes', 'succeeded', null],
      ['sent', 'succeeded', null],
    ],
  );
});

test('a stream that its connection no longer copies leaves the status, whose current_as_of moves on without it, while the history keeps its attempts, and a run of another connection leaves the streams of the first', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const notes = [record('notes', 'n1')];
  const streamsOf = ({ streams }: Awaited<ReturnType<typeof readPassStatus>>) =>
    streams.map(({ connection, stream }) => [connection, stream]);

  await run(
    url,
    connection(url, 'notes', { archive: [record('archive', 'a1')], notes }),
  );
  const both = await readPassStatus(url);
  await run(url, connection(url, 'notes', { notes }));
  const left = await readPassStatus(url);
  await run(url, connection(url, 'mail', { inbox: [record('inbox', 'i1')] }));
  const other = await readPassStatus(url);

  assert.deepEqual(streamsOf(both), [
    ['notes', 'archive'],
    ['notes', 'notes'],
  ]);
  assert.deepEqual(streamsOf(left), [['notes', 'notes']]);
  assert.equal(left.pass?.state, 'succeeded');
  assert.equal(left.pass.currentAsOf, left.pass.startedAt);
  assert.deepEqual(streamsOf(other), [
    ['mail', 'inbox'],
    ['notes', 'notes'],
  ]);
  assert.equal(other.pass?.currentAsOf, left.pass.startedAt);
  assert.deepEqual(
    [
      ...(await sql`
        SELECT stream FROM marts.extraction_coverage ORDER BY attempt_id, stream`),
    ],
    [
      { stream: 'archive' },
      { stream: 'notes' },
      { stream: 'notes' },
      { stream: 'inbox' },
    ],
  );
});

test('a stream reads when its newest ended attempt ended, so a first try that runs differs from a try after a failure', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  const first = heldStep();
  const second = heldStep();

  const failing = assert.rejects(
    run(
      url,
      connection(url, 'notes', {
        notes: [first.step, broken('The notes broke')],
      }),
    ),
    PipelineError,
  );
  await first.reached;
  const firstTry = await readPassStatus(url);
  first.release();
  await failing;
  const failed = await readPassStatus(url);
  const passing = run(
    url,
    connection(url, 'notes', { notes: [second.step, record('notes', 'n1')] }),
  );
  await second.reached;
  const secondTry = await readPassStatus(url);
  second.release();
  await passing;
  const loaded = await readPassStatus(url);

  const notes = { connection: 'notes', stream: 'notes' };
  const never = { lastSucceededAt: null, currency: null };
  assert.equal(failed.pass?.state, 'failed');
  assert.equal(loaded.pass?.state, 'succeeded');
  assert.deepEqual(
    [firstTry, failed, secondTry, loaded].map(({ streams }) => streams),
    [
      [
        {
          ...notes,
          ...never,
          state: 'running',
          error: null,
          lastCompletedAt: null,
        },
      ],
      [
        {
          ...notes,
          ...never,
          state: 'failed',
          error: 'The notes broke',
          lastCompletedAt: failed.pass.completedAt,
        },
      ],
      [
        {
          ...notes,
          ...never,
          state: 'running',
          error: null,
          lastCompletedAt: failed.pass.completedAt,
        },
      ],
      [
        {
          ...notes,
          state: 'succeeded',
          error: null,
          lastSucceededAt: loaded.pass.completedAt,
          currency: { kind: 'live', asOf: loaded.pass.startedAt },
          lastCompletedAt: loaded.pass.completedAt,
        },
      ],
    ],
  );
});

test('int64 and localTimestamp columns keep the int64 and date-time-local formats, as an inferred column keeps them', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const bookings = new Stream({
    name: 'bookings',
    jsonSchema: {
      type: 'object',
      description: 'Bookings.',
      properties: {
        id: { type: 'string', description: 'Booking id.' },
        start: { type: ['string', 'null'], description: 'Booking start.' },
        exact: {
          type: ['string', 'null'],
          description: 'Booking start to the 100 nanoseconds.',
        },
      },
    },
    supportedSyncModes: ['full_refresh'],
  });
  const destination = new PostgresDestination({ url });

  await new Pipeline({
    clock: globalThis,
    history: new PostgresSyncHistory({ url }),
    connections: [
      new Connection({
        name: 'raw',
        source: new Scripted([bookings], {
          bookings: [
            {
              stream: 'bookings',
              data: {
                id: '9007199254740993',
                start: '2026-10-01T08:30:00.123',
                exact: '2026-10-01T08:30:00.1234567',
              },
            },
            {
              stream: 'bookings',
              data: { id: '-9223372036854775808', start: null, exact: null },
            },
          ],
        }),
        destination,
        steps: [
          new Copy(
            bookings,
            destination.table('bookings', (columns) => [
              columns.int64('id'),
              columns.localTimestamp('start', 3),
              columns.localTimestamp('exact', 7),
            ]),
          ),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();

  assert.deepEqual(
    [
      ...(await sql`
        SELECT id::text AS id, to_char(start, 'YYYY-MM-DD"T"HH24:MI:SS.MS') AS start, exact::text AS exact
        FROM marts.bookings ORDER BY id`),
    ],
    [
      { id: '-9223372036854775808', start: null, exact: null },
      {
        id: '9007199254740993',
        start: '2026-10-01T08:30:00.123',
        exact: '2026-10-01T08:30:00.1234567',
      },
    ],
  );
  assert.deepEqual(
    [
      ...(await sql`
        SELECT column_name, data_type FROM information_schema.columns
        WHERE table_schema = '_warehouse' AND table_name = 'raw_bookings'
          AND column_name IN ('id', 'start', 'exact') ORDER BY column_name`),
    ],
    [
      { column_name: 'exact', data_type: 'text' },
      { column_name: 'id', data_type: 'bigint' },
      { column_name: 'start', data_type: 'timestamp without time zone' },
    ],
  );
});

// The failure type that readPassStatus reads after a pass that loads into
// the database of destinationUrl, while the history is in the database of url.
async function failureTypeOf(url: string, destinationUrl: string) {
  await assert.rejects(
    run(url, connection(destinationUrl, 'notes', { notes: [] })),
    PipelineError,
  );
  return (await readPassStatus(url)).pass?.failureType;
}

test('a load whose role may not make the schemas of the destination records the pass with the failure type config', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // Roles belong to the whole server, which other tests share.
  const role = `loader_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await sql.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
  clients.defer(async () => {
    await sql.unsafe(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
  });
  const loader = new URL(url);
  loader.username = role;
  loader.password = password;

  assert.equal(await failureTypeOf(url, loader.href), 'config');
});

test('a load whose role may not use the tables of its checkpoints, as after another role took them over, fails its copy with the failure type config', async () => {
  await using database = await server.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // Roles belong to the whole server, which other tests share.
  const role = `checkpoints_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await sql.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
  clients.defer(async () => {
    await sql.unsafe(`DROP OWNED BY ${role} CASCADE; DROP ROLE ${role}`);
  });
  await sql.unsafe(
    `GRANT CREATE ON DATABASE "${new URL(url).pathname.slice(1)}" TO ${role}`,
  );
  const loader = new URL(url);
  loader.username = role;
  loader.password = password;
  const stream = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'Records.',
      properties: { id: { type: 'string', description: 'Record id.' } },
    },
    sourceDefinedCursor: true,
    supportedSyncModes: ['incremental'],
  });
  const destination = new PostgresDestination({ url: loader.href });
  const pipeline = () =>
    new Pipeline({
      clock: globalThis,
      // The role applied the warehouse, so it owns every table it loads.
      history: new PostgresSyncHistory({ url: loader.href }),
      connections: [
        new Connection({
          name: 'notes',
          source: new Scripted([stream], { notes: [record('notes', 'a')] }),
          destination,
          steps: [
            new Copy(stream, destination.table('notes'), {
              id: 'notes',
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  // The host applies the warehouse with the role, which then owns the
  // checkpoints, and the role's first load succeeds.
  await warehouse.apply(postgresSession(client(loader.href, clients)), {
    rows: 'replace',
  });
  await pipeline().run();
  await sql.unsafe(
    'ALTER TABLE _warehouse.zukhruf_checkpoints OWNER TO CURRENT_USER',
  );

  const failure = await pipeline()
    .run()
    .then(
      () => assert.fail('the run succeeded'),
      (error: unknown) => error,
    );

  assert.ok(failure instanceof PipelineError, String(failure));
  assert.match(String(failure.errors[0]), /zukhruf_checkpoints/);
  assert.deepEqual(
    failure.results.flatMap(({ failures }) =>
      failures.map(({ failureType }) => failureType),
    ),
    ['config'],
  );
});

test('a load that the server refuses for its login, a wrong password, a role that may not log in or a database that is not there, records the pass with the failure type config', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const role = `nologin_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await sql.unsafe(`CREATE ROLE ${role} NOLOGIN PASSWORD '${password}'`);
  clients.defer(async () => {
    await sql.unsafe(`DROP ROLE ${role}`);
  });
  const wrongPassword = new URL(url);
  wrongPassword.password = 'not the password';
  const noLogin = new URL(url);
  noLogin.username = role;
  noLogin.password = password;
  const missingDatabase = new URL(url);
  missingDatabase.pathname = `/missing_${randomUUID().replaceAll('-', '')}`;

  assert.deepEqual(
    [
      await failureTypeOf(url, wrongPassword.href),
      await failureTypeOf(url, noLogin.href),
      await failureTypeOf(url, missingDatabase.href),
    ],
    ['config', 'config', 'config'],
  );
});

test('a load into a database where the host applied no warehouse declaration records the pass with the failure type config, since only a person can apply it', async () => {
  await using database = await databases.database();
  await using unapplied = await server.database();

  assert.equal(
    await failureTypeOf(database.connectionString, unapplied.connectionString),
    'config',
  );
});

test('a load that cannot reach the server is of the failure type transient, since a retry can reach it', async () => {
  await using database = await databases.database();
  const unreachable = new URL(database.connectionString);
  unreachable.hostname = '127.0.0.1';
  unreachable.port = '1';
  await using clients = new AsyncDisposableStack();
  const sql = client(unreachable.href, clients);

  const refused = await sql`SELECT 1`.then(
    () => assert.fail('the server answered'),
    (error: unknown) => error,
  );

  assert.deepEqual(
    [
      Error.isError(refused) && 'code' in refused ? refused.code : refused,
      new PostgresDestination({ url: unreachable.href }).failureType(refused),
    ],
    ['ECONNREFUSED', 'transient'],
  );
});
