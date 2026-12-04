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
export type Transaction = postgres.Sql;

// A run's one connection to the database, and its record in the numbering of the
// database: open from the start of the load until it is disposed, with a
// number for each commit. A connection's pass loads, and so does a refresh
// of a derived dataset. No transaction stays open between commits, so
// reading the source holds no locks on the targets and keeps nothing from
// vacuum.
export class PostgresLoad implements AsyncDisposable {
  readonly #connection: PostgresSession;
  readonly #clock: PipelineClock;
  readonly #retention: Temporal.Duration;
  readonly #owner: LoadOwner;
  readonly #id: string;
  // When the load began, which each row it writes keeps in loaded_at.
  readonly loadedAt: string;

  private constructor(
    connection: PostgresSession,
    owner: LoadOwner,
    { clock, retention }: Retaining,
    id: string,
    loadedAt: Date,
  ) {
    this.#connection = connection;
    this.#clock = clock;
    this.#retention = retention;
    this.#owner = owner;
    this.#id = id;
    this.loadedAt = loadedAt.toISOString();
  }

  get sql(): Transaction {
    return this.#connection.sql;
  }

  static async open(
    url: string,
    owner: LoadOwner,
    retaining: Retaining,
  ): Promise<PostgresLoad> {
    const connection = new PostgresSession(url, 'elt');
    try {
      const loadedAt = new Date(retaining.clock.Date.now());
      // The host applied the warehouse declaration; a load only checks it.
      await warehouse.check(postgresSession(connection.sql));
      const id = await openLoad(connection.sql, owner, loadedAt);
      return new PostgresLoad(connection, owner, retaining, id, loadedAt);
    } catch (error) {
      await connection[Symbol.asyncDispose]();
      throw error;
    }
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
      new Date(this.#clock.Date.now()),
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

  async [Symbol.asyncDispose](): Promise<void> {
    try {
      await closeLoad(this.sql, this.#id, new Date(this.#clock.Date.now()));
    } finally {
      await this.#connection[Symbol.asyncDispose]();
    }
  }
}

// What a load keeps of its destination: the clock that dates it, and how
// long the history keeps a position readable.
type Retaining = {
  readonly clock: PipelineClock;
  readonly retention: Temporal.Duration;
};
