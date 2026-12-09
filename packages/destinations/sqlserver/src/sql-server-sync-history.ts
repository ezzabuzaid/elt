import { hash } from 'node:crypto';

import {
  type Connection,
  type CopyOutcome,
  type DeclaredCopy,
  type FailureType,
  type RecordedPass,
  type StreamCheck,
  SyncHistory,
  copyStatus,
  errorMessage,
  passError,
  passFailureType,
  passStatus,
  recordedFailure,
} from '@eltjs/elt';
import {
  type SqlServerConnection,
  SqlServerDatabase,
  SqlServerUnavailableError,
} from '@eltjs/sdk-microsoft-sql-server';

import { sqlServerSession } from './sql-server-checkpoint-session.ts';
import {
  type SqlServerLogin,
  connect,
  transaction,
} from './sql-server-connection.ts';
import { SqlServerDestination } from './sql-server-destination.ts';
import { failureType } from './sql-server-failure-type.ts';
import { catalog, syncHistoryViews } from './sql-server-sync-history-schema.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import { publishViews } from './sql-server-views.ts';
import {
  attempts,
  checks,
  coverage,
  keyOf,
  warehouse,
} from './sql-server-warehouse.ts';

// The numbers of the errors of SQL Server for an object (208) or a column
// (207) that is not there.
const missingNumbers = new Set([207, 208]);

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
    return Error.isError(error) &&
      'number' in error &&
      typeof error.number === 'number' &&
      missingNumbers.has(error.number)
      ? 'config'
      : failureType(error);
  }

  protected override async recordChecks(
    connection: Connection<SqlServerTable>,
    streamChecks: readonly StreamCheck[],
  ): Promise<void> {
    await using session = await connect(this.#database, globalThis);
    await transaction(session, async () => {
      for (const { stream, at } of streamChecks)
        await session.query(
          `UPDATE ${checks} SET [checked_at] = CAST(@at AS datetimeoffset(3)) WHERE [connector_key] = ${keyOf('@connector')} AND [stream_key] = ${keyOf('@stream')};
           IF @@ROWCOUNT = 0
             INSERT INTO ${checks} ([connector], [stream], [checked_at]) VALUES (@connector, @stream, CAST(@at AS datetimeoffset(3)));`,
          { connector: connection.name, stream, at: at.toISOString() },
        );
    });
  }

  // Every selected stream is declared before reading, even if it produces no
  // rows or the process dies. The pass's own session holds an application
  // lock on its attempt until the pipeline disposes the pass, and the server
  // lets go of the locks of a session that ends, also of a killed process.
  // So an attempt of the connection that runs while no session holds its lock
  // will get no outcome, and the next attempt records it as failed (ADR
  // 0009).
  override async begin(
    connection: Connection<SqlServerTable>,
    copies: readonly DeclaredCopy<SqlServerTable>[],
    at: Date,
  ): Promise<RecordedPass<SqlServerTable>> {
    const session = await connect(this.#database, globalThis);
    try {
      const id = await transaction(session, async () => {
        await failEnded(session, connection.name, at);
        const [attempt] = await session.query(
          `INSERT INTO ${attempts} ([connector], [source], [started_at]) OUTPUT CONVERT(nvarchar(20), inserted.[id]) AS [id] VALUES (@connector, @source, CAST(@at AS datetimeoffset(3)))`,
          {
            connector: connection.name,
            source: connection.source.identity,
            at: at.toISOString(),
          },
        );
        if (typeof attempt?.id !== 'string')
          throw new Error('Sync attempt was not recorded');
        // A lock of the session outlives the transaction, so no reader sees
        // the attempt before its lock is held.
        await session.query(
          `DECLARE @result int;
           EXEC @result = sp_getapplock @Resource = @resource, @LockMode = N'Exclusive', @LockOwner = N'Session', @LockTimeout = 0;
           IF @result < 0 THROW 50000, N'The lock of the attempt was not granted', 1;`,
          { resource: attemptLock(attempt.id) },
        );
        for (const { copy, coverage: covered } of copies)
          await session.query(
            `INSERT INTO ${coverage} ([attempt_id], [stream], [target_table], [sync_mode], [destination_sync_mode], [description], [selection])
             VALUES (CAST(@attempt AS bigint), @stream, @target, @syncMode, @destinationSyncMode, @description, CAST(@selection AS json))`,
            {
              attempt: attempt.id,
              stream: copy.from.name,
              target: copy.to.name,
              syncMode: copy.configuration.syncMode,
              destinationSyncMode: copy.configuration.destinationSyncMode,
              description: covered.description,
              selection: JSON.stringify(covered.selection),
            },
          );
        return attempt.id;
      });
      // The session runs SELECT 1 each idle minute on real time, as no
      // caller has another correct value. When the server or the network ends
      // it all the same, the record goes on a session of its own and replaces
      // the failure that the next begin may have recorded (ADR 0016). A record
      // sets the same values again, so it is safe to repeat.
      const record = async (
        work: (session: SqlServerConnection) => Promise<void>,
      ) => {
        try {
          await transaction(session, () => work(session));
        } catch (error) {
          if (!sessionEnded(error)) throw error;
          await using again = await connect(this.#database, globalThis);
          await transaction(again, () => work(again));
        }
      };
      return {
        finish: (outcomes, upstream, ended) =>
          record((session) => finish(session, id, outcomes, upstream, ended)),
        fail: (error, failureType, ended) =>
          record((session) => fail(session, [id], error, failureType, ended)),
        [Symbol.asyncDispose]: () => session[Symbol.asyncDispose](),
      };
    } catch (error) {
      await session[Symbol.asyncDispose]();
      throw error;
    }
  }

  // Checks the warehouse that the host applied, which holds the history's
  // tables and the numbering, then publishes the views of the history and
  // the catalog with their descriptions; safe to repeat. A SQL Server
  // declaration cannot describe its views yet (zukhruf #6949), so the install
  // publishes them.
  override async install(): Promise<void> {
    await using session = await connect(this.#database, globalThis);
    await warehouse.check(sqlServerSession(session));
    await transaction(session, async () => {
      await publishViews(session, [...syncHistoryViews, catalog]);
    });
  }
}

// Whether a record failed because its session ended: the statement failed,
// or the statement and then the rollback of its transaction did, and the
// server rolled back what the session did not commit.
const sessionEnded = (error: unknown): boolean =>
  error instanceof SqlServerUnavailableError ||
  (error instanceof SuppressedError && sessionEnded(error.suppressed));

// The application lock of an attempt, named by its hash, as sp_getapplock
// keeps 255 characters of a name.
const attemptLock = (id: string) =>
  `elt-attempt-${hash('sha256', `elt:sync-attempt:${id}`).slice(0, 32)}`;

// Records as failed each attempt of connector that runs while no session
// holds its lock: the session that ran it ended first, so no outcome will
// come. Only the server knows which sessions live, so a try of each lock is
// the test, and the lock it takes ends with the transaction.
async function failEnded(
  session: SqlServerConnection,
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
  session: SqlServerConnection,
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

async function finish(
  session: SqlServerConnection,
  id: string,
  outcomes: readonly CopyOutcome<SqlServerTable>[],
  upstream: ReadonlyMap<string, Date>,
  ended: Date,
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
  for (const [stream, at] of upstream)
    await session.query(
      `UPDATE ${coverage} SET [upstream_current_as_of] = CAST(@at AS datetimeoffset(3)) WHERE [attempt_id] = CAST(@attempt AS bigint) AND [stream] = @stream`,
      { at: at.toISOString(), attempt: id, stream },
    );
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
