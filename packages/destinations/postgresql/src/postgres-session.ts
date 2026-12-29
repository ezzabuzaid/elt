import postgres from 'postgres';

import type { HistoryStop, PipelineClock } from '@eltjs/elt';

// A session, or a transaction of one, for work that runs only statements.
export type Queries = Pick<postgres.Sql, 'unsafe'>;

// A statement not yet sent. postgres.js sends statements in the order their
// then() is called and does not wait for one to answer before it sends the
// next, so statements awaited together in one Promise.all take one round
// trip, unless one with parameters must be described first. In a
// transaction they run in that order, and the first that fails fails the
// rest.
export type Statement = ReturnType<Queries['unsafe']>;

// postgres.js sends a statement with parameters in two round trips, a
// Describe to learn their types and then its run, unless the session
// prepared the same text before or each parameter is typed (sql.typed). A
// statement of fixed text is prepared, so each later run of it on the
// session takes one. A tagged template is prepared by postgres.js itself.
export const fixedText = { prepare: true } as const;

// The seconds that one statement may take, as the client counts them, before
// postgres.js cancels it and it fails with QUERY_TIMEOUT (ADR 0019): a
// network path that goes silent leaves a statement waiting for its answer
// with no end. 120 s, not the 60 s that three times the longest statement
// measured rounds up to (1.4 s, a page of the checkpoint scan in a full
// Calendar read on a 100 ms link): a writer batch may be 16 MiB (batchBytes),
// which takes about 56 s at 0.3 MB/s, and a statement that always runs out
// of time would be tried again forever. A URL that names query_timeout, as
// postgres.js reads it, keeps its own.
export function statementLimit(url: string): number {
  return Number(new URL(url).searchParams.get('query_timeout') ?? 120);
}

// A session, a transaction of one or a reserved connection, whose
// statements may name the types of their parameters.
type Typed = Pick<postgres.Sql, 'unsafe' | 'typed'>;

// The rows of a statement whose caller names no type of them, as postgres.js
// gives them.
type Rows = (postgres.Row & Iterable<postgres.Row>)[];

// The statements of a load, or of a refresh of a view, that stop with the
// signal of their owner, as Go's database/sql runs a statement of
// QueryContext (ADR 0050): once the signal aborts, postgres.js cancels the
// statement that runs, so its transaction rolls back, and fails each later
// one with 57014 before it is sent. None throws at once, so a statement that
// fails never leaves the ones sent with it unawaited.
export class Stopping implements Queries {
  readonly #sql: Typed;
  readonly #signal: AbortSignal | undefined;
  readonly typed: Typed['typed'];

  constructor(sql: Typed, signal: AbortSignal | undefined) {
    this.#sql = sql;
    this.#signal = signal;
    this.typed = sql.typed;
  }

  unsafe<T extends postgres.MaybeRow[] = Rows>(
    query: string,
    parameters?: postgres.ParameterOrJSON<never>[],
    options?: postgres.UnsafeQueryOptions,
  ): postgres.PendingQuery<T>;
  unsafe<T extends postgres.MaybeRow[] = Rows>(
    query: string,
    options: postgres.UnsafeQueryOptions,
  ): postgres.PendingQuery<T>;
  unsafe<T extends postgres.MaybeRow[]>(
    query: string,
    parameters?:
      postgres.ParameterOrJSON<never>[] | postgres.UnsafeQueryOptions,
    options?: postgres.UnsafeQueryOptions,
  ): postgres.PendingQuery<T> {
    const pending =
      parameters === undefined || Array.isArray(parameters)
        ? this.#sql.unsafe<T>(query, parameters, options)
        : this.#sql.unsafe<T>(query, parameters);
    return pending.signal(this.#signal);
  }
}

// The seconds that postgres.js waits for the connection to close once each
// statement ended.
const closeLimit = 5;

// One session, closed however the work using it ends.
export class PostgresSession implements AsyncDisposable {
  readonly sql: postgres.Sql;

  // Of postgres.js, in seconds: cancel_timeout is how long a canceled statement
  // waits for its answer before its connection closes, 5 unless set, and
  // idle_timeout how long the connection stays open with no statement, with no
  // end unless set.
  constructor(
    url: string,
    applicationName: string,
    options?: {
      readonly cancel_timeout?: number;
      readonly idle_timeout?: number;
    },
  ) {
    this.sql = postgres(url, {
      max: 1,
      // postgres.js replaces a connection after 30 to 60 minutes by default,
      // which silently drops a session's TEMP stages and session locks.
      max_lifetime: null,
      query_timeout: statementLimit(url),
      ...options,
      onnotice: () => {},
      connection: { application_name: applicationName },
    });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.sql.end({ timeout: closeLimit });
  }
}

// How long a session still runs once the signal of its owner aborted, however
// many statements it still sends: the cancel of the one that runs, the
// ROLLBACK, the drop of the stages, the close of the load, the record of the
// end of the pass and the close of the connection. Each session of a pass
// counts from the same abort, so the limit holds for them together, and a
// host that must stop within 10 s does, also over a silent link, where each
// statement alone would wait for the statement limit. When it cuts a session,
// Postgres rolls back what the session had open, drops its TEMP tables and
// lets go of its locks once it sees the connection end, and the next pass
// records the attempt as failed, as after a kill (ADR 0022).
const stopLimitMs = 8_000;

// The session of a pass or of a refresh, which ends within stopLimitMs once
// the signal of its owner aborted: when it does not close by then, its
// connection does.
export class OwnedSession extends PostgresSession {
  readonly #clock: PipelineClock;
  // What the dispose ends: the wait for the abort and, after it, the timer.
  readonly #waits = new DisposableStack();
  // When the session must have ended, on the clock: never, until the abort.
  #endsAt = Infinity;

  constructor(
    url: string,
    applicationName: string,
    { signal, clock }: HistoryStop,
  ) {
    super(url, applicationName);
    this.#clock = clock;
    const stop = () => {
      this.#endsAt = clock.performance.now() + stopLimitMs;
      const timer = clock.setTimeout(
        () => void this.sql.end({ timeout: 0 }),
        stopLimitMs,
      );
      this.#waits.defer(() => clock.clearTimeout(timer));
    };
    if (signal?.aborted === true) stop();
    else {
      signal?.addEventListener('abort', stop, { once: true });
      this.#waits.defer(() => signal?.removeEventListener('abort', stop));
    }
  }

  // postgres.js keeps the timeout of its first end(), so the timer goes and
  // the close gets what is left of stopLimitMs.
  override async [Symbol.asyncDispose](): Promise<void> {
    this.#waits.dispose();
    const left = (this.#endsAt - this.#clock.performance.now()) / 1000;
    await this.sql.end({ timeout: Math.min(closeLimit, Math.max(0, left)) });
  }
}

export function connectionUrl(url: string): string {
  const parsed = URL.parse(url);
  if (
    parsed === null ||
    (parsed.protocol !== 'postgres:' && parsed.protocol !== 'postgresql:')
  )
    throw new TypeError('Postgres requires a postgres:// connection URL');
  return url;
}

// Holds the advisory lock elt:<name> until the transaction ends. The type of the
// name goes with it, so the statement waits for no Describe and can go in one
// flight with others.
async function lock(sql: Typed, name: string): Promise<void> {
  await sql.unsafe(
    'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
    [sql.typed(`elt:${name}`, 25)],
    fixedText,
  );
}

// Serializes, until the transaction ends, the DDL that makes a schema and the
// objects its loads, views and checkpoints share: Postgres refuses a second
// session's CREATE SCHEMA or CREATE TABLE of the same name with 23505.
export async function lockSchema(sql: Typed, schema: string): Promise<void> {
  await lock(sql, schema);
}

// Serializes, until the transaction ends, the transactions that make the tables
// of the computed dataset of the qualified name dataset or expire their
// histories: two at once can make one table twice (23505), or wait for each
// other in a circle (40P01). It is not the lock of marts, as such a
// transaction reads every stored row and would hold back each view.
export async function lockDataset(sql: Typed, dataset: string): Promise<void> {
  await lock(sql, dataset);
}
