import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout } from 'node:timers/promises';

import { SemaphoreSlim } from '@zukhruf/async';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';
import { waitFor } from '@zukhruf/testing/async';
import { SqlServer } from '@zukhruf/testing/sqlserver';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  type CopyConfiguration,
  Gauge,
  Pipeline,
  Source,
  type SourceMessage,
  Stream,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  SqlServerDestination,
  type SqlServerLogin,
  SqlServerSyncHistory,
  warehouse,
} from './index.ts';

const sqlServer = new SqlServer({
  environment: process.env,
});

const emulation = await SqlServer.emulation({ environment: process.env });

// A database of its own for one test, which keeps row versions, as the
// destination needs. The admin reads the sessions of the pass and kills them.
async function scratch() {
  const database = await sqlServer.database();
  const login: SqlServerLogin = {
    server: database.host,
    port: database.port,
    database: database.database,
    user: database.user,
    password: database.password,
    trustServerCertificate: true,
  };
  const admin = new SqlServerDatabase(login).dataSource();
  await admin.query(
    `ALTER DATABASE [${database.database}] SET ALLOW_SNAPSHOT_ISOLATION ON; ALTER DATABASE [${database.database}] SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
    {},
  );
  // The warehouse, which a host applies before the first load.
  {
    await using host = new SqlServerDatabase(login).dataSource();
    await warehouse.apply(host, { rows: 'keep' });
  }
  return {
    login,
    admin,
    async [Symbol.asyncDispose]() {
      await admin[Symbol.asyncDispose]();
      await database[Symbol.asyncDispose]();
    },
  };
}

class Filled extends Gauge<number> {
  protected async read(): Promise<number> {
    return 0;
  }
}

// A wait the test ends, and a promise that settles once the read reached it.
function latch() {
  const reached = Promise.withResolvers<void>();
  const released = Promise.withResolvers<void>();
  return {
    reached: reached.promise,
    release: () => released.resolve(),
    step: async () => {
      reached.resolve();
      await released.promise;
    },
  };
}

// One note, read after a wait.
class Waiting extends Source {
  readonly identity = 'waiting';
  readonly stream = new Stream({
    name: 'notes',
    jsonSchema: {
      type: 'object',
      description: 'A note.',
      properties: { n: { type: 'integer', description: 'The note.' } },
      required: ['n'],
    },
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  protected readonly catalog = new Catalog([this.stream]);
  readonly #wait: () => Promise<void>;

  constructor(wait: () => Promise<void>) {
    super();
    this.#wait = wait;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async currentAsOf() {
    return null;
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  override changeSignals(streams: readonly Stream[]): ChangeSignal[] {
    return [{ gauge: new Filled(), streams, interval: 1000, timeout: 1000 }];
  }

  protected override async *extract(
    configuration: CopyConfiguration,
  ): AsyncIterable<SourceMessage> {
    await this.#wait();
    yield { stream: configuration.stream.name, data: { n: 1 } };
    yield {
      type: 'STATE',
      stream: configuration.stream.name,
      state: { after: 1 },
    };
  }
}

// A pass of one copy of the notes into marts.notes.
function pass(login: SqlServerLogin, source: Waiting) {
  const destination = new SqlServerDestination({ login });
  return new Pipeline({
    clock: globalThis,
    history: new SqlServerSyncHistory({ login }),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [
          new Copy(source.stream, destination.table('notes'), {
            id: 'notes:notes',
            syncMode: 'full_refresh',
            destinationSyncMode: 'append',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  }).run();
}

// Each other session of the database: when its last statement ended, and
// how many application locks it holds.
async function sessions(admin: SqlServerQueryable) {
  const rows = await admin.query(
    `SELECT s.session_id AS spid, s.last_request_end_time AS ended,
       (SELECT COUNT(*) FROM sys.dm_tran_locks AS l WHERE l.request_session_id = s.session_id AND l.resource_type = N'APPLICATION') AS locks
     FROM sys.dm_exec_sessions AS s
     WHERE s.database_id = DB_ID() AND s.is_user_process = 1 AND s.session_id <> @@SPID
     ORDER BY s.session_id`,
    {},
  );
  return rows.map(({ spid, ended, locks }) => {
    assert.ok(ended instanceof Date);
    return { spid: Number(spid), ended: ended.getTime(), locks: Number(locks) };
  });
}

// Runs text in a transaction of dataSource, and holds the transaction open
// until its disposal, which commits it (a copy of `holding` in the tests of
// sdk-microsoft-sql-server and source-microsoft-sql-server).
async function holding(dataSource: SqlServerQueryable, text: string) {
  const ran = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const transaction = dataSource.transaction(async (open) => {
    await open.query(text, {});
    ran.resolve();
    await release.promise;
  });
  await Promise.race([ran.promise, transaction]);
  return {
    [Symbol.asyncDispose]: async () => {
      release.resolve();
      await transaction;
    },
  };
}

test(
  'a pass whose history session the server ends while the stream waits records its outcome on a session of its own, and its run gives its result',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const wait = latch();
    const source = new Waiting(wait.step);
    const passing = pass(database.login, source);
    await wait.reached;

    try {
      const history = (await sessions(database.admin)).find(
        ({ locks }) => locks === 1,
      );
      await database.admin.query(`KILL ${Number(history?.spid)}`, {});
    } finally {
      wait.release();
    }
    const results = await passing;

    assert.deepEqual(
      results.map(({ count }) => count),
      [1],
    );
    assert.deepEqual(
      await database.admin.query(
        'SELECT a.status, a.error, c.status AS stream, c.written_count AS written FROM marts.sync_attempts AS a JOIN marts.extraction_coverage AS c ON c.attempt_id = a.attempt_id',
        {},
      ),
      [{ status: 'succeeded', error: null, stream: 'succeeded', written: '1' }],
    );
  },
);

test(
  'a pass whose record of the outcome loses its session to the server records it again on another session',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const wait = latch();
    const source = new Waiting(wait.step);
    const passing = pass(database.login, source);
    await wait.reached;

    await using holder = new SqlServerDatabase(database.login).dataSource();
    // The record of the outcome waits for the rows that holder locks.
    const held = await holding(
      holder,
      'SELECT COUNT(*) AS [rows] FROM _warehouse.extraction_coverage WITH (UPDLOCK, HOLDLOCK)',
    );
    try {
      wait.release();
      const recording = await waitFor(
        async () => {
          const [blocked] = await database.admin.query(
            'SELECT session_id AS [spid] FROM sys.dm_exec_requests WHERE blocking_session_id <> 0 AND database_id = DB_ID()',
            {},
          );
          assert.ok(blocked !== undefined);
          return Number(blocked.spid);
        },
        { signal: t.signal },
      );
      await database.admin.query(`KILL ${recording}`, {});
    } finally {
      wait.release();
      await held[Symbol.asyncDispose]();
    }
    const results = await passing;

    assert.deepEqual(
      results.map(({ count }) => count),
      [1],
    );
    assert.deepEqual(
      await database.admin.query(
        'SELECT a.status, a.error, c.status AS stream FROM marts.sync_attempts AS a JOIN marts.extraction_coverage AS c ON c.attempt_id = a.attempt_id',
        {},
      ),
      [{ status: 'succeeded', error: null, stream: 'succeeded' }],
    );
  },
);

test(
  'a run whose sessions without a lock the server ends while the stream waits loads the stream: its stage is a table of _warehouse, so an attempt that meets an ended session fails as transient with no error of its stage, and the retry loads it',
  { skip: emulation },
  async () => {
    await using database = await scratch();
    const wait = latch();
    const source = new Waiting(wait.step);
    const passing = pass(database.login, source);
    await wait.reached;

    try {
      for (const { spid } of (await sessions(database.admin)).filter(
        ({ locks }) => locks === 0,
      ))
        await database.admin.query(`KILL ${spid}`, {});
    } finally {
      wait.release();
    }
    const results = await passing;

    assert.deepEqual(
      results.map(({ count }) => count),
      [1],
    );
    // SQL Server answers the KILL of an idle session before the client reads
    // the end of its socket, so the first borrow after it can still get the
    // ended session: the request is sent, and then it fails (#7826).
    const attempts = await database.admin.query(
      'SELECT status, error, failure_type FROM marts.sync_attempts ORDER BY attempt_id',
      {},
    );
    assert.deepEqual(attempts.at(-1), {
      status: 'succeeded',
      error: null,
      failure_type: null,
    });
    for (const { status, error, failure_type } of attempts.slice(0, -1)) {
      assert.deepEqual([status, failure_type], ['failed', 'transient']);
      assert.doesNotMatch(String(error), /208|_elt_stage_/);
    }
  },
);

test(
  'a pass whose load session the server ends in the middle of a commit fails its attempt as transient with no error of its stage, and the run retries the pass and resolves with the stream loaded, as the history records the failed attempt and then the success',
  { skip: emulation },
  async (t) => {
    await using database = await scratch();
    const wait = latch();
    const source = new Waiting(wait.step);
    const passing = pass(database.login, source);
    await wait.reached;

    await using holder = new SqlServerDatabase(database.login).dataSource();
    // The commit takes the number of the load, and waits for the row of the
    // load that holder locks.
    const held = await holding(
      holder,
      'SELECT COUNT(*) AS [loads] FROM _warehouse._elt_loads WITH (XLOCK, HOLDLOCK)',
    );
    try {
      wait.release();
      const committing = await waitFor(
        async () => {
          const [blocked] = await database.admin.query(
            'SELECT session_id AS [spid] FROM sys.dm_exec_requests WHERE blocking_session_id <> 0 AND database_id = DB_ID()',
            {},
          );
          assert.ok(blocked !== undefined);
          return Number(blocked.spid);
        },
        { signal: t.signal },
      );
      await database.admin.query(`KILL ${committing}`, {});
    } finally {
      wait.release();
      await held[Symbol.asyncDispose]();
    }
    const results = await passing;

    assert.deepEqual(
      results.map(({ count }) => count),
      [1],
    );
    const [failed, succeeded, ...others] = await database.admin.query(
      'SELECT status, error, failure_type FROM marts.sync_attempts ORDER BY attempt_id',
      {},
    );
    assert.deepEqual(others, []);
    assert.deepEqual(
      [failed?.status, failed?.failure_type, succeeded?.status],
      ['failed', 'transient', 'succeeded'],
    );
    assert.match(
      String(failed?.error),
      /notes:notes: Cannot continue the execution because the session is in the kill state\./,
    );
    assert.doesNotMatch(String(failed?.error), /208|_elt_stage_/);
  },
);
