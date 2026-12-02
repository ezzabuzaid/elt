import postgres from 'postgres';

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

import { postgresSession } from './postgres-checkpoint-session.ts';
import { PostgresDestination } from './postgres-destination.ts';
import { PostgresSession } from './postgres-session.ts';
import {
  attempts,
  checks,
  coverage as coverageTable,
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
  ): Promise<void> {
    await this.#write(async (transaction) => {
      for (const { stream, at } of streamChecks)
        await transaction`
          INSERT INTO ${transaction.unsafe(checks)} (connector, stream, checked_at)
          VALUES (${connection.name}, ${stream}, ${at})
          ON CONFLICT (connector, stream) DO UPDATE SET checked_at = excluded.checked_at`;
    });
  }

  // Every selected stream is declared before reading, even if it produces no
  // rows or the process dies. The pass's own session holds a lock on its
  // attempt until the pipeline disposes the pass, and Postgres lets go of
  // the locks of a session that ends, also of a killed process. So an attempt
  // of the connection that runs while no session holds its lock will get no
  // outcome, and the next attempt records it as failed, as Que and GoodJob
  // tell a running job from an abandoned one by its advisory lock.
  override async begin(
    connection: Connection<PostgresTable>,
    copies: readonly DeclaredCopy<PostgresTable>[],
    at: Date,
  ): Promise<RecordedPass<PostgresTable>> {
    const session = new PostgresSession(this.#url, 'elt-sync-history');
    try {
      const id = await session.sql.begin(async (transaction) => {
        await failEnded(transaction, connection.name, at);
        const [attempt] = await transaction<{ id: string }[]>`
          INSERT INTO ${transaction.unsafe(attempts)} (connector, source, started_at)
          VALUES (${connection.name}, ${connection.source.identity}, ${at}) RETURNING id`;
        if (attempt === undefined)
          throw new Error('Sync attempt was not recorded');
        // A session lock outlives the transaction, so no reader sees the
        // attempt before its lock is held. A try never waits: when the hash
        // of another running attempt takes the key, that key is held anyway.
        await transaction`
          SELECT pg_try_advisory_lock(${transaction.unsafe(attemptLock)}, hashtext(${attempt.id}))`;
        for (const { copy, coverage } of copies)
          await transaction`
            INSERT INTO ${transaction.unsafe(coverageTable)}
              (attempt_id, stream, target_table, sync_mode,
               destination_sync_mode, description, selection)
            VALUES (${attempt.id}, ${copy.from.name},
              ${copy.to.name}, ${copy.configuration.syncMode},
              ${copy.configuration.destinationSyncMode}, ${coverage.description},
              ${transaction.json(coverage.selection)})`;
        return attempt.id;
      });
      return {
        finish: async (outcomes, upstream, ended) => {
          await session.sql.begin((transaction) =>
            finish(transaction, id, outcomes, upstream, ended),
          );
        },
        fail: async (error, failureType, ended) => {
          await session.sql.begin((transaction) =>
            fail(transaction, [id], error, failureType, ended),
          );
        },
        [Symbol.asyncDispose]: () => session[Symbol.asyncDispose](),
      };
    } catch (error) {
      await session[Symbol.asyncDispose]();
      throw error;
    }
  }

  // Checks the warehouse declaration, which the host applied, with the views
  // of the history and the catalog and their descriptions, and throws
  // SchemaDriftError when an object of it is missing or stale. It runs no
  // DDL.
  override async install(): Promise<void> {
    await this.#connect((sql) => warehouse.check(postgresSession(sql)));
  }

  #write<T>(work: (transaction: postgres.TransactionSql) => Promise<T>) {
    return this.#connect((sql) => sql.begin(work));
  }

  async #connect<T>(work: (sql: postgres.Sql) => Promise<T>): Promise<T> {
    const sql = postgres(this.#url, {
      max: 1,
      onnotice: () => {},
      connection: { application_name: 'elt-sync-history' },
    });
    try {
      return await work(sql);
    } finally {
      await sql.end();
    }
  }
}

// The key space of the lock that the session of each running attempt holds,
// apart from the two-key locks of the checkpoints and the commit numbers.
const attemptLock = `hashtext('elt:sync-attempt')`;

// Records as failed each attempt of connector that runs while no session
// holds its lock: the session that ran it ended first, so no outcome will
// come. Only Postgres knows which sessions live, so a try of each lock is the
// test, and the lock it takes ends with the transaction.
async function failEnded(
  transaction: postgres.TransactionSql,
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
      new Error(
        'The session running this pass ended before the pass did: its process stopped, or lost the database',
      ),
      'system',
      at,
    );
}

// Attempts that produced no outcomes, so what they committed is unknown.
async function fail(
  transaction: postgres.TransactionSql,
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

async function finish(
  transaction: postgres.TransactionSql,
  id: string,
  outcomes: readonly CopyOutcome<PostgresTable>[],
  upstream: ReadonlyMap<string, Date>,
  ended: Date,
): Promise<void> {
  for (const outcome of outcomes)
    await transaction`
      UPDATE ${transaction.unsafe(coverageTable)} SET
        status = ${copyStatus(outcome)},
        written_count = ${outcome.count}, deleted_count = ${outcome.deleted},
        failures = ${transaction.json(outcome.failures.map(recordedFailure))}
      WHERE attempt_id = ${id} AND stream = ${outcome.copy.from.name}`;
  for (const [stream, at] of upstream)
    await transaction`
      UPDATE ${transaction.unsafe(coverageTable)} SET upstream_current_as_of = ${at}
      WHERE attempt_id = ${id} AND stream = ${stream}`;
  await transaction`
    UPDATE ${transaction.unsafe(attempts)} SET completed_at = ${ended},
      status = ${passStatus(outcomes)}, error = ${passError(outcomes)},
      failure_type = ${passFailureType(outcomes)}
    WHERE id = ${id}`;
}
