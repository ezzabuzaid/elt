import assert from 'node:assert/strict';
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
  type CopyOutcome,
  Gauge,
  Pipeline,
  Source,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import {
  PostgresDestination,
  PostgresSyncHistory,
  type PostgresTable,
} from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

const streams = ['alpha', 'beta', 'gamma'].map(
  (name) =>
    new Stream({
      name,
      jsonSchema: {
        type: 'object',
        description: 'A record.',
        properties: { id: { type: 'string', description: 'Record id.' } },
      },
      supportedSyncModes: ['full_refresh'],
    }),
);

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

// Two records of each stream. Each read of alpha runs midway between its two
// records, with the number of that read, from 1. A check reads the version
// every 100 ms.
class Records extends Source {
  readonly identity = 'records';
  protected readonly catalog = new Catalog(streams);
  readonly #midway: (read: number) => Promise<void>;
  #reads = 0;
  version = 0;

  constructor(midway: (read: number) => Promise<void>) {
    super();
    this.#midway = midway;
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

  override changeSignals(watched: readonly Stream[]): ChangeSignal[] {
    return [
      {
        gauge: new Version(() => this.version),
        streams: watched,
        interval: 100,
        timeout: 1000,
      },
    ];
  }

  protected override async *extract({ stream }: CopyConfiguration) {
    yield { stream: stream.name, data: { id: `${stream.name}-1` } };
    if (stream.name === 'alpha') await this.#midway(++this.#reads);
    yield { stream: stream.name, data: { id: `${stream.name}-2` } };
  }
}

// A database of its own, a pipeline that copies each stream into it, and
// the database's own session for the test.
async function recordsDatabase() {
  const database = await databases.database();
  const url = database.connectionString;
  const sql = postgres(url, { max: 1, onnotice: () => {} });
  const destination = new PostgresDestination({ url });
  const pipeline = (source: Records) =>
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
      connections: [
        new Connection({
          name: 'records',
          source,
          destination,
          steps: streams.map(
            (stream) => new Copy(stream, destination.table(stream.name)),
          ),
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  // Ends each backend of the database that the application named, as a
  // restart of Postgres ends it, and gives how many it ended. The load names
  // its session elt, and the sync history elt-sync-history.
  const terminate = async (application: string) => {
    const ended = await sql<{ ended: boolean }[]>`
      SELECT pg_terminate_backend(pid, 5000) AS ended FROM pg_stat_activity
      WHERE datname = current_database() AND application_name = ${application}`;
    return ended.filter(({ ended }) => ended).length;
  };
  // The status, the error and the failure type of each attempt, the oldest
  // first.
  const attempts = () =>
    sql<
      { status: string; error: string | null; failure_type: string | null }[]
    >`
      SELECT status, error, failure_type FROM _warehouse.sync_attempts ORDER BY id`;
  // The ids each stream's table holds.
  const loaded = async () =>
    Object.fromEntries(
      await Promise.all(
        streams.map(async ({ name }): Promise<[string, string[]]> => [
          name,
          (
            await sql.unsafe<{ id: string }[]>(
              `SELECT id FROM _warehouse.raw_${name} ORDER BY id`,
            )
          ).map(({ id }) => id),
        ]),
      ),
    );
  return {
    pipeline,
    terminate,
    loaded,
    attempts,
    async [Symbol.asyncDispose]() {
      await sql.end();
      await database[Symbol.asyncDispose]();
    },
  };
}

// Each copy's stream, with the failure type and the code of each of its
// failures.
const failures = (outcomes: readonly CopyOutcome<PostgresTable>[]) =>
  outcomes.map(({ copy, failures }) => [
    copy.from.name,
    failures.map(
      ({ failureType, error }) =>
        `${failureType} ${Error.isError(error) && 'code' in error ? String(error.code) : String(error)}`,
    ),
  ]);

// Whether every copy failed, each failure transient and of a lost connection:
// the statement that met the ended backend (57P01), or one sent on the
// connection after it (CONNECTION_CLOSED); never a statement that ran on a
// new backend without the pass's stages (42P01, 3F000).
const lostConnection = (outcomes: readonly CopyOutcome<PostgresTable>[]) =>
  outcomes.every(
    ({ failures }) =>
      failures.length > 0 &&
      failures.every(
        ({ failureType, error }) =>
          failureType === 'transient' &&
          Error.isError(error) &&
          'code' in error &&
          ['57P01', 'CONNECTION_CLOSED'].includes(String(error.code)),
      ),
  );

const everyRecord = {
  alpha: ['alpha-1', 'alpha-2'],
  beta: ['beta-1', 'beta-2'],
  gamma: ['gamma-1', 'gamma-2'],
};

test('a run whose load loses its session retries the copies that lost it, and resolves with every stream loaded, as the history records the failed attempt as transient and then the success', async () => {
  await using database = await recordsDatabase();
  const ended = Promise.withResolvers<number>();
  const source = new Records(async (read) => {
    if (read === 1) ended.resolve(await database.terminate('elt'));
  });

  const results = await database.pipeline(source).run();

  assert.equal(await ended.promise, 1);
  assert.deepEqual(
    results.map(({ copy, count }) => [copy.from.name, count]),
    [
      ['alpha', 2],
      ['beta', 2],
      ['gamma', 2],
    ],
  );
  assert.deepEqual(
    (await database.attempts()).map(({ status, failure_type }) => [
      status,
      failure_type,
    ]),
    [
      ['failed', 'transient'],
      ['succeeded', null],
    ],
  );
  assert.deepEqual(await database.loaded(), everyRecord);
});

test('a run whose sync history loses the session of its pass retries the pass, and resolves with every stream loaded, as the history records that attempt as failed and then the success', async () => {
  await using database = await recordsDatabase();
  const ended = Promise.withResolvers<number>();
  const source = new Records(async (read) => {
    if (read === 1) ended.resolve(await database.terminate('elt-sync-history'));
  });

  const results = await database.pipeline(source).run();

  assert.equal(await ended.promise, 1);
  // Each full-refresh copy committed its 2 rows in the lost pass and again in
  // the retried pass, and a copy's count adds up the commits of its attempts.
  assert.deepEqual(
    results.map(({ copy, count }) => [copy.from.name, count]),
    [
      ['alpha', 4],
      ['beta', 4],
      ['gamma', 4],
    ],
  );
  assert.deepEqual(
    (await database.attempts()).map(({ status, error }) => [status, error]),
    [
      [
        'failed',
        'The session running this pass ended before the pass did: its process stopped, or lost the database',
      ],
      ['succeeded', null],
    ],
  );
  assert.deepEqual(await database.loaded(), everyRecord);
});

test('under a watch, a pass whose load loses its session fails every copy as transient with the lost connection, and the next pass loads every stream', async (t) => {
  await using database = await recordsDatabase();
  const ended = Promise.withResolvers<number>();
  const source = new Records(async (read) => {
    if (read === 2) ended.resolve(await database.terminate('elt'));
  });
  const controller = new AbortController();
  const watching = database
    .pipeline(source)
    .watch({ signal: AbortSignal.any([controller.signal, t.signal]) });
  try {
    const first = await watching.next();
    source.version = 1;
    const lost = await watching.next();
    const healed = await watching.next();

    assert.equal(await ended.promise, 1);
    assert.ok(!first.done);
    assert.equal(first.value.kind, 'pass');
    assert.ok(!lost.done);
    assert.strictEqual(lost.value.kind, 'pass', lost.value.kind);
    assert.ok(
      lostConnection(lost.value.outcomes),
      failures(lost.value.outcomes).join(' '),
    );
    assert.ok(!healed.done);
    assert.strictEqual(healed.value.kind, 'pass', healed.value.kind);
    assert.deepEqual(failures(healed.value.outcomes), [
      ['alpha', []],
      ['beta', []],
      ['gamma', []],
    ]);
    assert.deepEqual(await database.loaded(), everyRecord);
  } finally {
    controller.abort();
    await watching.return(undefined);
  }
});
