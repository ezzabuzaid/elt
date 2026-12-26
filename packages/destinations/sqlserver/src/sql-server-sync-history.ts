import { hash } from 'node:crypto';

import type { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  SqlServerColumnNotFoundError,
  SqlServerConnectionClosedError,
  type SqlServerQueryable,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

import {
  type Connection,
  type CopyOutcome,
  type DeclaredCopy,
  type FailureType,
  type RecordedPass,
  type RecordedUpstream,
  type StreamCheck,
  SyncHistory,
  checkedUpstream,
  copyStatus,
  errorMessage,
  passError,
  passFailureType,
  passStatus,
  passUpstreams,
  recordedFailure,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { type SqlServerLogin, takeLock } from './sql-server-connection.ts';
import { SqlServerDestination } from './sql-server-destination.ts';
import { failureType } from './sql-server-failure-type.ts';
import { catalog, syncHistoryViews } from './sql-server-sync-history-schema.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import { publishViews } from './sql-server-views.ts';
import {
  attempts,
  connectionStreams,
  coverage,
  keyOf,
  streamUpstreams,
  warehouse,
} from './sql-server-warehouse.ts';

// Records every pass in the _warehouse schema, and shows readers that history
// and the catalog through views in marts, as in elt-postgresql. A user that
// reads the database as of a position with its own session needs the
// numbering, which the host grants with grantReading.
export class SqlServerSyncHistory extends SyncHistory<SqlServerTable> {
  readonly #database: SqlServerDatabase;

  constructor({ login }: { login: SqlServerLogin }) {
    super();
    this.#database = new SqlServerDatabase(login);
    Object.freeze(this);
  }

  override validate({ name, destination }: Connection<SqlServerTable>): void {
    if (!(destination instanceof SqlServerDestination))
      throw new TypeError(
        `Connection ${name}: SQL Server sync history records SQL Server destinations only`,
      );
  }

  // What the destination calls config, and an object (208) or a column (207)
  // of the history that is not there: the history runs only its own
  // statements on the tables of the warehouse declaration, so only the
  // host's apply of the declaration brings them back. Every other error is
  // system, such as a server that cannot be reached.
  override failureType(error: unknown): FailureType {
    return error instanceof SqlServerTableDoesNotExistError ||
      error instanceof SqlServerColumnNotFoundError
      ? 'config'
      : failureType(error);
  }

  protected override async recordChecks(
    connection: Connection<SqlServerTable>,
    streamChecks: readonly StreamCheck[],
  ): Promise<void> {
    await using dataSource = this.#database.dataSource();
    await dataSource.transaction((transaction) =>
      recordUpstreams(
        transaction,
        connection.name,
        streamChecks.map(checkedUpstream),
      ),
    );
  }

  // Every selected stream is declared before reading, even if it produces no
  // rows or the process dies. A transaction of the pass, on a connection of
  // its own, holds an application lock on its attempt until the pipeline
  // disposes the pass, and the server lets go of the locks of a transaction
  // whose session ends, also of a killed process. So an attempt of the
  // connection that runs while no transaction holds its lock will get no
  // outcome, and the next attempt records it as failed (ADR 0009). A record
  // borrows a connection of the data source of the pass, so a record after
  // the server or the network ended the session of the lock replaces the
  // failure that the next begin may have recorded. A record sets the same
  // values again, so it is safe to repeat: one whose session ended runs once
  // more.
  override async begin(
    connection: Connection<SqlServerTable>,
    copies: readonly DeclaredCopy<SqlServerTable>[],
    at: Date,
  ): Promise<RecordedPass<SqlServerTable>> {
    await using stack = new AsyncDisposableStack();
    const dataSource = stack.use(this.#database.dataSource());
    const id = await dataSource.transaction(async (recording) => {
      await failEnded(recording, connection.name, at);
      const [attempt] = await recording.query(
        `INSERT INTO ${attempts} ([connector], [source], [started_at]) OUTPUT CONVERT(nvarchar(20), inserted.[id]) AS [id] VALUES (@connector, @source, CAST(@at AS datetimeoffset(3)))`,
        {
          connector: connection.name,
          source: connection.source.identity,
          at: at.toISOString(),
        },
      );
      if (typeof attempt?.id !== 'string')
        throw new Error('Sync attempt was not recorded');
      // The lock is held before the attempt commits, so no reader sees the
      // attempt before its lock is held.
      stack.use(await holdLock(dataSource, attemptLock(attempt.id)));
      // A copy whose stream the run never described has no coverage.
      for (const declared of copies)
        await recording.query(
          `INSERT INTO ${coverage} ([attempt_id], [stream], [target_table], [sync_mode], [destination_sync_mode], [description], [selection])
           VALUES (CAST(@attempt AS bigint), @stream, @target, @syncMode, @destinationSyncMode, @description, CAST(@selection AS json))`,
          {
            attempt: attempt.id,
            stream: declared.copy.from.name,
            target: declared.copy.to.name,
            syncMode: declared.copy.modes.syncMode,
            destinationSyncMode: declared.copy.modes.destinationSyncMode,
            description:
              'coverage' in declared ? declared.coverage.description : null,
            selection:
              'coverage' in declared
                ? JSON.stringify(declared.coverage.selection)
                : null,
          },
        );
      return attempt.id;
    });
    const owned = stack.move();
    const record = async (
      work: (recording: SqlServerQueryable) => Promise<void>,
    ) => {
      try {
        await dataSource.transaction(work);
      } catch (error) {
        if (!(error instanceof SqlServerConnectionClosedError)) throw error;
        await dataSource.transaction(work);
      }
    };
    return {
      finish: (outcomes, upstreams, ended) =>
        record((recording) =>
          finish(recording, id, outcomes, ended, {
            connector: connection.name,
            upstreams: passUpstreams(outcomes, upstreams, at),
          }),
        ),
      fail: (error, failureType, ended) =>
        record((recording) => fail(recording, [id], error, failureType, ended)),
      [Symbol.asyncDispose]: () => owned.disposeAsync(),
    };
  }

  // Checks the warehouse that the host applied, which holds the history's
  // tables and the numbering, then publishes the views of the history and
  // the catalog with their descriptions; safe to repeat. A SQL Server
  // declaration cannot describe its views yet (zukhruf #6949), so the install
  // publishes them. Then records the streams that each connection copies in
  // place of those it copied before, which the status views regard, in the
  // same transaction: the lock of marts that publishViews holds makes two
  // installs take turns.
  override async install(
    connections: readonly Connection<SqlServerTable>[],
  ): Promise<void> {
    await using dataSource = this.#database.dataSource();
    await warehouse.check(dataSource);
    await dataSource.transaction(async (transaction) => {
      await publishViews(transaction, [...syncHistoryViews, catalog]);
      await recordStreams(transaction, connections);
    });
  }
}

async function recordStreams(
  session: SqlServerQueryable,
  connections: readonly Connection<SqlServerTable>[],
): Promise<void> {
  for (const { name, streams } of connections)
    await session.query(
      `UPDATE ${connectionStreams} SET [streams] = CAST(@streams AS json) WHERE [connector_key] = ${keyOf('@connector')};
       IF @@ROWCOUNT = 0
         INSERT INTO ${connectionStreams} ([connector], [streams]) VALUES (@connector, CAST(@streams AS json));`,
      { connector: name, streams: JSON.stringify(streams) },
    );
}

// Holds the application lock resource in a transaction of its own, on a
// connection of the data source that it keeps until it is disposed. A
// session that the server or the network ended let go of the lock with its
// transaction, so its dispose has nothing left to release.
async function holdLock(
  dataSource: MssqlDataSource,
  resource: string,
): Promise<AsyncDisposable> {
  const { promise: granted, resolve: grant }: PromiseWithResolvers<void> =
    Promise.withResolvers();
  const { promise: released, resolve: release }: PromiseWithResolvers<void> =
    Promise.withResolvers();
  const held = dataSource.transaction(async (holding) => {
    await holding.query(
      `DECLARE @result int;
       EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = 0;
       IF @result < 0 THROW 50000, N'The lock of the attempt was not granted', 1;`,
      { resource },
    );
    grant();
    await released;
  });
  await Promise.race([granted, held]);
  return {
    [Symbol.asyncDispose]: async () => {
      release();
      try {
        await held;
      } catch (error) {
        if (!(error instanceof SqlServerConnectionClosedError)) throw error;
      }
    },
  };
}

// The application lock of an attempt, named by its hash, as sp_getapplock
// keeps 255 characters of a name.
const attemptLock = (id: string) =>
  `elt-attempt-${hash('sha256', `elt:sync-attempt:${id}`).slice(0, 32)}`;

// Records as failed each attempt of connector that runs while no session
// holds its lock: the session that ran it ended first, so no outcome will
// come. Only the server knows which sessions live, so a try of each lock is
// the test, and the lock it takes ends with the transaction.
async function failEnded(
  session: SqlServerQueryable,
  connector: string,
  at: Date,
): Promise<void> {
  const running = await session.query(
    `SELECT CONVERT(nvarchar(20), [id]) AS [id] FROM ${attempts} WHERE [connector] = @connector AND [status] = N'running'`,
    { connector },
  );
  const ended: string[] = [];
  for (const { id } of running) {
    const [lock] = await session.query(
      `DECLARE @result int;
       EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Transaction', @LockTimeout = 0;
       SELECT @result AS [result];`,
      { resource: attemptLock(String(id)) },
    );
    if (typeof lock?.result === 'number' && lock.result >= 0)
      ended.push(String(id));
  }
  if (ended.length > 0)
    await fail(
      session,
      ended,
      new Error(
        'The session running this pass ended before the pass did: its process stopped, or lost the database',
      ),
      'system',
      at,
    );
}

// Attempts that produced no outcomes, so what they committed is unknown.
async function fail(
  session: SqlServerQueryable,
  ids: readonly string[],
  error: unknown,
  failureType: FailureType,
  at: Date,
): Promise<void> {
  await session.query(
    `UPDATE ${coverage} SET [status] = N'failed', [failures] = CAST(@failures AS json)
     WHERE [attempt_id] IN (SELECT CAST([value] AS bigint) FROM OPENJSON(@ids));
     UPDATE ${attempts} SET [status] = N'failed', [completed_at] = CAST(@at AS datetimeoffset(3)), [error] = @error, [failure_type] = @failureType
     WHERE [id] IN (SELECT CAST([value] AS bigint) FROM OPENJSON(@ids));`,
    {
      ids: JSON.stringify(ids),
      failures: JSON.stringify([
        recordedFailure({ partition: null, error, failureType }),
      ]),
      at: at.toISOString(),
      error: errorMessage(error),
      failureType,
    },
  );
}

// Records what sources answered of the upstreams of streams of connector.
// current_as_of never goes back, and the rest follows the last recorded
// answer: GREATEST skips NULLs. The records of one connection share its rows,
// so they take turns by its lock, and none inserts a row that another one
// inserts (error 2627) or waits for a row of one that waits for it (error
// 1205), whatever the order of their streams (ADR 0009).
async function recordUpstreams(
  session: SqlServerQueryable,
  connector: string,
  upstreams: readonly RecordedUpstream[],
): Promise<void> {
  await takeLock(session, `${streamUpstreams}:${connector}`);
  for (const upstream of upstreams)
    await session.query(
      `UPDATE ${streamUpstreams} SET [current_as_of] = GREATEST([current_as_of], CAST(@current_as_of AS datetimeoffset(3))), [upstream] = @upstream, [writer_id] = @writer_id, [writer_name] = @writer_name
       WHERE [connector_key] = ${keyOf('@connector')} AND [stream_key] = ${keyOf('@stream')};
       IF @@ROWCOUNT = 0
         INSERT INTO ${streamUpstreams} ([connector], [stream], [current_as_of], [upstream], [writer_id], [writer_name])
         VALUES (@connector, @stream, CAST(@current_as_of AS datetimeoffset(3)), @upstream, @writer_id, @writer_name);`,
      { connector, ...upstream },
    );
}

async function finish(
  session: SqlServerQueryable,
  id: string,
  outcomes: readonly CopyOutcome<SqlServerTable>[],
  ended: Date,
  {
    connector,
    upstreams,
  }: {
    readonly connector: string;
    readonly upstreams: readonly RecordedUpstream[];
  },
): Promise<void> {
  for (const outcome of outcomes)
    await session.query(
      `UPDATE ${coverage} SET [status] = @status, [written_count] = CAST(@written AS bigint), [deleted_count] = CAST(@deleted AS bigint), [failures] = CAST(@failures AS json)
       WHERE [attempt_id] = CAST(@attempt AS bigint) AND [stream] = @stream`,
      {
        status: copyStatus(outcome),
        written: String(outcome.count),
        deleted: String(outcome.deleted),
        failures: JSON.stringify(outcome.failures.map(recordedFailure)),
        attempt: id,
        stream: outcome.copy.from.name,
      },
    );
  await recordUpstreams(session, connector, upstreams);
  await session.query(
    `UPDATE ${attempts} SET [completed_at] = CAST(@ended AS datetimeoffset(3)), [status] = @status, [error] = @error, [failure_type] = @failureType WHERE [id] = CAST(@attempt AS bigint)`,
    {
      ended: ended.toISOString(),
      status: passStatus(outcomes),
      error: passError(outcomes),
      failureType: passFailureType(outcomes),
      attempt: id,
    },
  );
}
