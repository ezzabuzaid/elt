import postgres from 'postgres';

import {
  type Connection,
  type CopyOutcome,
  type DeclaredCopy,
  type FailureType,
  type HistoryStop,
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

import { postgresSession } from './postgres-checkpoint-session.ts';
import { PostgresDestination } from './postgres-destination.ts';
import { failureType } from './postgres-failure-type.ts';
import { OwnedSession } from './postgres-session.ts';
import {
  attemptLock,
  attempts,
  connectionStreams,
  coverage as coverageTable,
  endedSession,
  streamUpstreams,
} from './postgres-sync-history-schema.ts';
import type { PostgresTable } from './postgres-table.ts';
import { warehouse } from './postgres-warehouse.ts';

// Records every pass in the _warehouse schema, and shows readers that history
// and the catalog through views in marts. Its tables and views are the
// warehouse declaration's, which the host applies. Who may read marts is the
// database's own grant, and who may read the database as of a position, the
// host's grantReading.
export class PostgresSyncHistory extends SyncHistory<PostgresTable> {
  readonly #url: string;

  constructor({ url }: { url: string }) {
    super();
    this.#url = url;
    Object.freeze(this);
  }

  override validate({ name, destination }: Connection<PostgresTable>): void {
    if (!(destination instanceof PostgresDestination))
      throw new TypeError(
        `Connection ${name}: Postgres sync history records Postgres destinations only`,
      );
  }

  protected override async recordChecks(
    connection: Connection<PostgresTable>,
    streamChecks: readonly StreamCheck[],
    stop: HistoryStop,
  ): Promise<void> {
    await this.#connect(stop, (sql) =>
      recordUpstreams(sql, connection.name, streamChecks.map(checkedUpstream)),
    );
  }

  // Every selected stream is declared before reading, even if it produces no
  // rows or the process dies. The pass's own session holds a lock on its
  // attempt until the pipeline disposes the pass, and Postgres lets go of
  // the locks of a session that ends, also of a killed process. So an attempt
  // of the connection that runs while no session holds its lock will get no
  // outcome, and the next attempt records it as failed, as Que and GoodJob
  // tell a running job from an abandoned one by its advisory lock. The
  // session's connection is reserved, so postgres.js never replaces it: once
  // the session ends, finish and fail fail, and the next begin records the
  // attempt as failed, as it records one whose process stopped (ADR 0016). So
  // it does with one whose end the session could not record within the limit
  // of a stopped pass (ADR 0022).
  override async begin(
    connection: Connection<PostgresTable>,
    copies: readonly DeclaredCopy<PostgresTable>[],
    at: Date,
    stop: HistoryStop,
  ): Promise<RecordedPass<PostgresTable>> {
    await using pass = new AsyncDisposableStack();
    const session = pass.use(
      new OwnedSession(this.#url, 'elt-sync-history', stop),
    );
    const sql = pass.use(await session.sql.reserve());
    const id = await inTransaction(sql, async () => {
      await failEnded(sql, connection.name, at);
      const [attempt] = await sql<{ id: string }[]>`
        INSERT INTO ${sql.unsafe(attempts)} (connector, source, started_at)
        VALUES (${connection.name}, ${connection.source.identity}, ${at}) RETURNING id`;
      if (attempt === undefined)
        throw new Error('Sync attempt was not recorded');
      // A session lock outlives the transaction, so no reader sees the
      // attempt before its lock is held. A try never waits: when the hash
      // of another running attempt takes the key, that key is held anyway.
      // The lock and the coverage go out together, and run in order.
      await Promise.all([
        sql`
          SELECT pg_try_advisory_lock(${sql.unsafe(attemptLock)}, hashtext(${attempt.id}))`,
        sql`
          INSERT INTO ${sql.unsafe(coverageTable)}
            (attempt_id, stream, target_table, sync_mode,
             destination_sync_mode, description, selection)
          SELECT ${attempt.id}::bigint, stream, target_table, sync_mode,
            destination_sync_mode, description, selection
          FROM jsonb_to_recordset(${sql.json(
            // A copy whose stream the run never described has no coverage.
            copies.map((declared) => ({
              stream: declared.copy.from.name,
              target_table: declared.copy.to.name,
              sync_mode: declared.copy.modes.syncMode,
              destination_sync_mode: declared.copy.modes.destinationSyncMode,
              description:
                'coverage' in declared ? declared.coverage.description : null,
              selection:
                'coverage' in declared ? declared.coverage.selection : null,
            })),
          )}) AS c(stream text, target_table text, sync_mode text,
            destination_sync_mode text, description text, selection jsonb)`,
      ]);
      return attempt.id;
    });
    const owned = pass.move();
    return {
      finish: (outcomes, upstreams, ended) =>
        inTransaction(sql, () =>
          finish(sql, id, outcomes, ended, {
            connector: connection.name,
            upstreams: passUpstreams(outcomes, upstreams, at),
          }),
        ),
      fail: (error, failureType, ended) =>
        inTransaction(sql, () => fail(sql, [id], error, failureType, ended)),
      [Symbol.asyncDispose]: () => owned.disposeAsync(),
    };
  }

  // Checks the warehouse declaration, which the host applied, with the views
  // of the history and the catalog and their descriptions, and throws
  // SchemaDriftError when an object of it is missing or stale. It runs no
  // DDL. Then records the streams that each connection copies in place of
  // those it copied before, which the status views regard. The rows are in
  // the order of their connections, so two installs of the same connections
  // wait for each other and never deadlock (40P01).
  override async install(
    connections: readonly Connection<PostgresTable>[],
    _at: Date,
    stop: HistoryStop,
  ): Promise<void> {
    await this.#connect(stop, async (sql) => {
      await warehouse.check(postgresSession(sql));
      await sql`
        INSERT INTO ${sql.unsafe(connectionStreams)} (connector, streams)
        SELECT connector, streams
        FROM jsonb_to_recordset(${sql.json(
          connections.map(({ name, streams }) => ({
            connector: name,
            streams,
          })),
        )}) AS c(connector text, streams text[])
        ORDER BY connector
        ON CONFLICT (connector) DO UPDATE SET streams = excluded.streams`;
    });
  }

  // What the destination calls config, and a table or a column of the
  // history that is not there (42P01, 42703): the history runs only its own
  // statements on the tables of the warehouse declaration, and has no TEMP
  // table that a lost session takes away, so only the host's apply of the
  // declaration brings it back. Every other error is system, such as a
  // server that cannot be reached.
  override failureType(error: unknown): FailureType {
    return error instanceof postgres.PostgresError &&
      missingCodes.has(error.code)
      ? 'config'
      : failureType(error);
  }

  async #connect<T>(
    stop: HistoryStop,
    work: (sql: postgres.Sql) => Promise<T>,
  ): Promise<T> {
    await using session = new OwnedSession(this.#url, 'elt-sync-history', stop);
    return await work(session.sql);
  }
}

// Runs work in a transaction of sql, a reserved connection, which has no
// sql.begin. work sends its statements on sql, and awaits each, so a failed
// statement fails work, and the transaction rolls back.
async function inTransaction<T>(
  sql: postgres.ReservedSql,
  work: () => Promise<T>,
): Promise<T> {
  await sql`BEGIN`;
  try {
    const result = await work();
    await sql`COMMIT`;
    return result;
  } catch (error) {
    await sql`ROLLBACK`;
    throw error;
  }
}

// The SQLSTATE codes of a table (42P01) or a column (42703) that is not there.
const missingCodes = new Set(['42P01', '42703']);

// Records as failed each attempt of connector that runs while no session
// holds its lock: the session that ran it ended first, so no outcome will
// come. Only Postgres knows which sessions live, so a try of each lock is the
// test, and the lock it takes ends with the transaction.
async function failEnded(
  transaction: postgres.ReservedSql,
  connector: string,
  at: Date,
): Promise<void> {
  const ended = await transaction<{ id: string }[]>`
    WITH running AS MATERIALIZED (
      SELECT id FROM ${transaction.unsafe(attempts)}
      WHERE connector = ${connector} AND status = 'running'
    )
    SELECT id FROM running
    WHERE pg_try_advisory_xact_lock(${transaction.unsafe(attemptLock)}, hashtext(id::text))`;
  if (ended.length > 0)
    await fail(
      transaction,
      ended.map(({ id }) => id),
      new Error(endedSession.error),
      endedSession.failureType,
      at,
    );
}

// Attempts that produced no outcomes, so what they committed is unknown.
async function fail(
  transaction: postgres.ReservedSql,
  ids: readonly string[],
  error: unknown,
  failureType: FailureType,
  at: Date,
): Promise<void> {
  await transaction`
    UPDATE ${transaction.unsafe(coverageTable)} SET status = 'failed',
      failures = ${transaction.json([recordedFailure({ partition: null, error, failureType })])}
    WHERE attempt_id IN ${transaction(ids)}`;
  await transaction`
    UPDATE ${transaction.unsafe(attempts)} SET status = 'failed',
      completed_at = ${at}, error = ${errorMessage(error)},
      failure_type = ${failureType}
    WHERE id IN ${transaction(ids)}`;
}

// Records what sources answered of the upstreams of streams of connector.
// current_as_of never goes back, and the rest follows the last recorded
// answer: GREATEST skips NULLs. A connection copies each stream once, so no stream is
// twice in one batch, which one INSERT could not update twice. The rows are in
// the order of their streams, so two records of one connection wait for each
// other and never deadlock (40P01).
async function recordUpstreams(
  sql: postgres.ReservedSql | postgres.Sql,
  connector: string,
  upstreams: readonly RecordedUpstream[],
): Promise<void> {
  await sql`
    INSERT INTO ${sql.unsafe(streamUpstreams)} AS u
      (connector, stream, current_as_of, upstream, writer_id, writer_name)
    SELECT ${connector}, stream, current_as_of, upstream, writer_id, writer_name
    FROM jsonb_to_recordset(${sql.json(upstreams)}) AS r(stream text,
      current_as_of timestamptz, upstream text, writer_id text, writer_name text)
    ORDER BY stream
    ON CONFLICT (connector, stream) DO UPDATE SET
      current_as_of = GREATEST(u.current_as_of, excluded.current_as_of),
      upstream = excluded.upstream, writer_id = excluded.writer_id,
      writer_name = excluded.writer_name`;
}

async function finish(
  transaction: postgres.ReservedSql,
  id: string,
  outcomes: readonly CopyOutcome<PostgresTable>[],
  ended: Date,
  {
    connector,
    upstreams,
  }: {
    readonly connector: string;
    readonly upstreams: readonly RecordedUpstream[];
  },
): Promise<void> {
  // A connection copies each stream once, so each row of the coverage
  // matches one outcome. The three statements go out together and run in
  // order.
  await Promise.all([
    transaction`
      UPDATE ${transaction.unsafe(coverageTable)} AS c SET
        status = o.status, written_count = o.written_count,
        deleted_count = o.deleted_count, failures = o.failures
      FROM jsonb_to_recordset(${transaction.json(
        outcomes.map((outcome) => ({
          stream: outcome.copy.from.name,
          status: copyStatus(outcome),
          written_count: outcome.count,
          deleted_count: outcome.deleted,
          failures: outcome.failures.map(recordedFailure),
        })),
      )})
        AS o(stream text, status text, written_count bigint,
          deleted_count bigint, failures jsonb)
      WHERE c.attempt_id = ${id} AND c.stream = o.stream`,
    recordUpstreams(transaction, connector, upstreams),
    transaction`
      UPDATE ${transaction.unsafe(attempts)} SET completed_at = ${ended},
        status = ${passStatus(outcomes)}, error = ${passError(outcomes)},
        failure_type = ${passFailureType(outcomes)}
      WHERE id = ${id}`,
  ]);
}
