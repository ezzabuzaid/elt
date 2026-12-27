import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';

import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  Source,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  readPassStatus,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const error =
  'The session running this pass ended before the pass did: its process stopped, or lost the database';
const began = new Date(Date.UTC(2026, 0, 1));
const later = new Date(Date.UTC(2026, 0, 2));

// Has the notes stream, which no test here reads: each test begins its passes
// on the sync history itself, as a pipeline does before it reads.
class Notes extends Source {
  readonly identity = 'notes';
  readonly notes = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'Notes.',
      properties: { id: { type: 'string', description: 'Note id.' } },
    },
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.notes]);

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(): ChangeSignal[] {
    return [];
  }

  protected override async *extract() {}
}

// Installs the history for a connection of that name, which copies notes, and
// begins a pass of it, as a pipeline does.
async function begin(url: string, name: string, at: Date) {
  const source = new Notes();
  const destination = new PostgresDestination({ url });
  const copy = new Copy(source.notes, destination.table('notes'));
  const connection = new Connection({
    name,
    source,
    destination,
    steps: [copy],
  });
  const history = new PostgresSyncHistory({ url });
  await history.install([connection], at, {
    signal: undefined,
    clock: globalThis,
  });
  return await history.begin(
    connection,
    [{ copy, coverage: source.coverage() }],
    at,
    { signal: undefined, clock: globalThis },
  );
}

function client(url: string, stack: AsyncDisposableStack): postgres.Sql {
  return stack.use(postgres(url, { max: 1, onnotice: () => {} }));
}

// Ends each session of the sync history in the database of sql, as a restart
// of Postgres ends it, and gives how many it ended.
async function endSessions(sql: postgres.Sql): Promise<number> {
  const ended = await sql<{ ended: boolean }[]>`
    SELECT pg_terminate_backend(pid, 5000) AS ended FROM pg_stat_activity
    WHERE datname = current_database() AND application_name = 'elt-sync-history'`;
  return ended.filter(({ ended }) => ended).length;
}

const connectorStatuses = async (sql: postgres.ISql) => [
  ...(await sql`
    SELECT connector, status, error, failure_type, completed_at
    FROM marts.sync_status ORDER BY connector`),
];

const streamStatuses = async (sql: postgres.ISql) => [
  ...(await sql`
    SELECT s.connector, s.status, s.completed_at, c.status AS copy_status,
      c.completed_at AS copy_completed_at, c.failures->0->>'error' AS error
    FROM marts.stream_status s JOIN marts.extraction_coverage c
      ON c.attempt_id = s.latest_attempt_id AND c.stream = s.stream
    ORDER BY s.connector`),
];

const runs = {
  connector: {
    status: 'running',
    error: null,
    failure_type: null,
    completed_at: null,
  },
  stream: {
    status: 'running',
    completed_at: null,
    copy_status: 'running',
    copy_completed_at: null,
    error: null,
  },
};
const ended = {
  connector: {
    status: 'failed',
    error,
    failure_type: 'system',
    completed_at: began,
  },
  stream: {
    status: 'failed',
    completed_at: began,
    copy_status: 'failed',
    copy_completed_at: began,
    error,
  },
};

test('the status views read each pass whose session lives as running, whatever the sign of the hash of its attempt', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const names = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
  for (const name of names) clients.use(await begin(url, name, began));

  const connectors = await connectorStatuses(sql);
  const streams = await streamStatuses(sql);

  assert.deepEqual(
    [
      ...(await sql`
        SELECT DISTINCT sign(hashtext(id::text))::int AS sign
        FROM _warehouse.sync_attempts ORDER BY sign`),
    ],
    [{ sign: -1 }, { sign: 1 }],
  );
  assert.deepEqual(
    connectors,
    names.map((connector) => ({ connector, ...runs.connector })),
  );
  assert.deepEqual(
    streams,
    names.map((connector) => ({ connector, ...runs.stream })),
  );
});

test('once the session of a pass ends, the status views and readPassStatus read the pass as failed with no new pass begun, its row still says running, and the next pass of its connection records the failure', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const stored = async () => [
    ...(await sql`
      SELECT a.status, a.completed_at, a.error, a.failure_type,
        c.status AS copy_status, c.failures->0->>'error' AS copy_error
      FROM _warehouse.sync_attempts a
      JOIN _warehouse.extraction_coverage c ON c.attempt_id = a.id
      ORDER BY a.id`),
  ];
  clients.use(await begin(url, 'notes', began));

  const sessions = await endSessions(sql);
  const connectors = await connectorStatuses(sql);
  const streams = await streamStatuses(sql);
  const status = await readPassStatus(url);
  const left = await stored();
  clients.use(await begin(url, 'notes', later));
  const next = await stored();

  const running = {
    status: 'running',
    completed_at: null,
    error: null,
    failure_type: null,
    copy_status: 'running',
    copy_error: null,
  };
  assert.equal(sessions, 1);
  assert.deepEqual(connectors, [{ connector: 'notes', ...ended.connector }]);
  assert.deepEqual(streams, [{ connector: 'notes', ...ended.stream }]);
  assert.deepEqual(status, {
    pass: {
      state: 'failed',
      startedAt: began.toISOString(),
      completedAt: began.toISOString(),
      lastSucceededAt: null,
      currentAsOf: null,
      error,
      failureType: 'system',
    },
    streams: [
      {
        connection: 'notes',
        stream: 'notes',
        state: 'failed',
        error,
        lastCompletedAt: began.toISOString(),
        lastSucceededAt: null,
        currency: null,
      },
    ],
  });
  assert.deepEqual(left, [running]);
  assert.deepEqual(next, [
    {
      status: 'failed',
      completed_at: later,
      error,
      failure_type: 'system',
      copy_status: 'failed',
      copy_error: error,
    },
    running,
  ]);
});

test('a pass of the same attempt in another database of the server does not keep a pass whose session ended running', async () => {
  await using database = await databases.database();
  await using other = await databases.database();
  await using clients = new AsyncDisposableStack();
  const sql = client(database.connectionString, clients);
  const otherSql = client(other.connectionString, clients);
  clients.use(await begin(database.connectionString, 'notes', began));
  clients.use(await begin(other.connectionString, 'notes', began));

  await endSessions(sql);
  const here = await connectorStatuses(sql);
  const there = await connectorStatuses(otherSql);

  assert.deepEqual(
    await sql`SELECT id FROM _warehouse.sync_attempts`,
    await otherSql`SELECT id FROM _warehouse.sync_attempts`,
  );
  assert.deepEqual(here, [{ connector: 'notes', ...ended.connector }]);
  assert.deepEqual(there, [{ connector: 'notes', ...runs.connector }]);
});

test('a snapshot from before a pass recorded its outcome reads the pass as running, also after its session ended', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  const failure = new Error('The upstream broke');

  const read = await sql.begin(
    'ISOLATION LEVEL REPEATABLE READ READ ONLY',
    async (snapshot) => {
      {
        await using pass = await begin(url, 'notes', began);
        // The first statement of the transaction takes its snapshot.
        await snapshot`SELECT FROM marts.sync_status`;
        await pass.fail(failure, 'config', later);
      }
      return {
        connectors: await connectorStatuses(snapshot),
        streams: await streamStatuses(snapshot),
      };
    },
  );
  const after = await connectorStatuses(sql);

  assert.deepEqual(read, {
    connectors: [{ connector: 'notes', ...runs.connector }],
    streams: [{ connector: 'notes', ...runs.stream }],
  });
  assert.deepEqual(after, [
    {
      connector: 'notes',
      status: 'failed',
      error: failure.message,
      failure_type: 'config',
      completed_at: later,
    },
  ]);
});

test('a role that may read only marts reads a live pass as running and an ended one as failed', async () => {
  await using database = await databases.database();
  await using clients = new AsyncDisposableStack();
  const url = database.connectionString;
  const sql = client(url, clients);
  // Roles belong to the whole server, which other tests share.
  const role = `reader_${randomUUID().replaceAll('-', '')}`;
  const password = randomUUID();
  await sql.unsafe(`CREATE ROLE ${role} LOGIN PASSWORD '${password}'`);
  clients.defer(async () => {
    await sql.unsafe(`DROP OWNED BY ${role}; DROP ROLE ${role}`);
  });
  await sql.unsafe(`
    GRANT USAGE ON SCHEMA marts TO ${role};
    GRANT SELECT ON ALL TABLES IN SCHEMA marts TO ${role}`);
  const readerUrl = new URL(url);
  readerUrl.username = role;
  readerUrl.password = password;
  const reader = client(readerUrl.href, clients);
  clients.use(await begin(url, 'ended', began));
  await endSessions(sql);
  clients.use(await begin(url, 'live', began));

  const connectors = await connectorStatuses(reader);
  const streams = await streamStatuses(reader);

  await assert.rejects(reader`SELECT FROM _warehouse.sync_attempts`, {
    code: '42501',
  });
  assert.deepEqual(connectors, [
    { connector: 'ended', ...ended.connector },
    { connector: 'live', ...runs.connector },
  ]);
  assert.deepEqual(streams, [
    { connector: 'ended', ...ended.stream },
    { connector: 'live', ...runs.stream },
  ]);
});
