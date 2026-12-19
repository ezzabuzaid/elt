import type { PostgresQueryable } from '@zukhruf/sql/postgres';
import { PostgresJsReservedQueryable } from '@zukhruf/sql/postgres-js';
import type postgres from 'postgres';

import type { PipelineClock } from '@eltjs/elt';

import { postgresSession } from './postgres-checkpoint-session.ts';
import {
  type LoadOwner,
  closeLoad,
  commitNumber,
  openLoad,
  releaseGate,
} from './postgres-numbering.ts';
import { PostgresSession, type Statement } from './postgres-session.ts';
import { warehouse } from './postgres-warehouse.ts';

// The load's one connection, inside one commit's transaction or on its own.
export type Transaction = postgres.ReservedSql;

// A run's one connection to the database, and its record in the numbering of the
// database: open from the start of the load until it is disposed, with a
// number for each commit. A connection's pass loads, and so does a refresh
// of a derived dataset. No transaction stays open between commits, so
// reading the source holds no locks on the targets and keeps nothing from
// vacuum.
// The connection is reserved: postgres.js never replaces a reserved
// connection, so once its session ends, as a restart of Postgres ends it,
// each statement of the load fails, and none runs on a new session without
// the load's TEMP stages (ADR 0016).
export class PostgresLoad implements AsyncDisposable {
  readonly #connection: AsyncDisposableStack;
  // The clock of the pipeline, which dates the load and bounds each fetch of
  // a cursor on its connection.
  readonly clock: PipelineClock;
  readonly #retention: Temporal.Duration;
  readonly #owner: LoadOwner;
  readonly #id: string;
  readonly sql: Transaction;
  // The port of @zukhruf/sql on the load's connection, for the checkpoint
  // stores of the load: each call and each transaction runs on the
  // connection that holds the load's TEMP stages, so a stage's merge commits
  // in the transaction of the checkpoint (ADR 0013). A transaction that fails
  // lets go of the gate, as transaction does.
  readonly queryable: PostgresQueryable;
  // When the load began, which each row it writes keeps in loaded_at.
  readonly loadedAt: string;

  private constructor(
    connection: AsyncDisposableStack,
    sql: Transaction,
    owner: LoadOwner,
    { clock, retention }: Retaining,
    id: string,
    loadedAt: Date,
  ) {
    this.#connection = connection;
    this.sql = sql;
    const queryable = new PostgresJsReservedQueryable(sql);
    this.queryable = {
      query: (text, parameters, options) =>
        queryable.query(text, parameters, options),
      transaction: async (work, options) => {
        try {
          return await queryable.transaction(work, options);
        } catch (error) {
          await releaseGate(sql);
          throw error;
        }
      },
    };
    this.clock = clock;
    this.#retention = retention;
    this.#owner = owner;
    this.#id = id;
    this.loadedAt = loadedAt.toISOString();
  }

  // The check and the record of the load run in sql.begin, which a reserved
  // connection does not have, on the session's one connection before the
  // load reserves it; neither leaves anything on the session.
  static async open(
    url: string,
    owner: LoadOwner,
    retaining: Retaining,
  ): Promise<PostgresLoad> {
    await using connection = new AsyncDisposableStack();
    const session = connection.use(new PostgresSession(url, 'elt'));
    const loadedAt = new Date(retaining.clock.Date.now());
    // The host applied the warehouse declaration; a load only checks it.
    await warehouse.check(postgresSession(session.sql));
    const id = await openLoad(session.sql, owner, loadedAt);
    const sql = connection.use(await session.sql.reserve());
    return new PostgresLoad(
      connection.move(),
      sql,
      owner,
      retaining,
      id,
      loadedAt,
    );
  }

  // What work does becomes durable and visible together, or not at all. A
  // failure lets go of the gate a commit number holds while it is taken.
  // BEGIN goes out with the first statements of work, which run after it.
  // work may send the COMMIT that ending gives with its last statements, and
  // sends none after it; else COMMIT goes out once work is done. A COMMIT of
  // a transaction a statement failed in answers ROLLBACK, with no error.
  async transaction<T>(
    work: (sql: Transaction, ending: () => Statement) => Promise<T>,
  ): Promise<T> {
    const begun = this.sql.unsafe('BEGIN').execute();
    let ending: Statement | undefined;
    try {
      const [, result] = await Promise.all([
        begun,
        work(this.sql, () => (ending = this.sql.unsafe('COMMIT'))),
      ]);
      const { command } = await (ending ?? this.sql.unsafe('COMMIT'));
      if (command !== 'COMMIT')
        throw new Error(`The transaction ended in ${command}, not COMMIT`);
      return result;
    } catch (error) {
      await this.sql.unsafe('ROLLBACK');
      await releaseGate(this.sql);
      throw error;
    }
  }

  // Makes the transaction it runs in a commit of this load, and gives its
  // number.
  async number(sql: Transaction): Promise<number> {
    const [number] = await this.numbered(sql, async () => undefined);
    return number;
  }

  // As number, with the commit's own first statements, which alongside
  // sends with the numbering's, and what they read.
  numbered<T>(
    sql: Transaction,
    alongside: () => Promise<T>,
  ): Promise<[number, T]> {
    return commitNumber(
      sql,
      { load: this.#id, owner: this.#owner },
      new Date(this.clock.Date.now()),
      this.#retention,
      alongside,
    );
  }

  // A transaction that is a commit of this load, with its number.
  commit<T>(
    work: (sql: Transaction, committedIn: number) => Promise<T>,
  ): Promise<T> {
    return this.transaction(async (sql) => work(sql, await this.number(sql)));
  }

  // Releases the connection, then ends the session.
  async [Symbol.asyncDispose](): Promise<void> {
    await using _connection = this.#connection;
    await closeLoad(this.sql, this.#id, new Date(this.clock.Date.now()));
  }
}

// What a load keeps of its destination: the clock that dates it, and how
// long the history keeps a position readable.
type Retaining = {
  readonly clock: PipelineClock;
  readonly retention: Temporal.Duration;
};
