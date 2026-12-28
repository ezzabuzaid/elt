import { addAbortListener } from 'node:events';

import postgres from 'postgres';

import { DatabaseFiles, type FailureType } from '@eltjs/elt';

import { postgresSession } from './postgres-checkpoint-session.ts';
import { failureType } from './postgres-failure-type.ts';
import { PostgresSession, Stopping, fixedText } from './postgres-session.ts';
import { filesTable as table, warehouse } from './postgres-warehouse.ts';

// The files of a copy in the database of its destination, in
// _warehouse._elt_files, which readers of marts do not see (ADR 0010). Each
// statement is of fixed text, so the session prepares it once and each later
// run of it takes one round trip. Each stops with the signal of its operation
// (elt ADR 0050) and commits on its own.
export class PostgresFiles extends DatabaseFiles<PostgresSession> {
  override readonly identity = JSON.stringify({ type: 'postgres-files' });
  readonly #url: string;

  constructor(url: string) {
    super('_warehouse._elt_files');
    this.#url = url;
    Object.freeze(this);
  }

  // The table is the warehouse declaration's, which the host applied: the
  // session checks it, and throws SchemaDriftError when it is missing or
  // stale. The session waits 1 s for the answer to a cancel, not 5 s, and
  // closes its connection without one, as a server that did not get the whole
  // chunk of a slow link cannot answer: nothing needs the answer, since each
  // statement commits on its own and a stopped save leaves pending chunks
  // only. The next statement connects again. A storage that closes while it
  // connects destroys the connection, and does not wait for a silent link.
  protected override async connect(
    signal: AbortSignal,
  ): Promise<PostgresSession> {
    const session = new PostgresSession(this.#url, 'elt-files', {
      cancel_timeout: 1,
    });
    using _closed = addAbortListener(
      signal,
      () => void session.sql.end({ timeout: 0 }),
    );
    try {
      await warehouse.check(postgresSession(session.sql));
      return session;
    } catch (error) {
      await session[Symbol.asyncDispose]();
      throw error;
    }
  }

  // Runs a statement until signal aborts. Operations with signals of their own
  // share the session, and Postgres cancels what a session runs when the cancel
  // comes, not the statement that it was meant for: the cancel of one that
  // just ended hits the one sent behind it. So a statement that was canceled
  // while its own signal did not abort runs again, one time, as a server that
  // cancels it for its own reason, such as its statement_timeout, does so
  // each time. A canceled statement changed nothing. One statement at a time,
  // as SqlServerFiles sends them, would take a round trip for each of the reads
  // that a computed dataset makes side by side (ADR 0022).
  async #query(
    { sql }: PostgresSession,
    text: string,
    parameters: postgres.ParameterOrJSON<never>[],
    signal: AbortSignal | undefined,
  ): Promise<readonly postgres.Row[]> {
    const statements = new Stopping(sql, signal);
    const run = () =>
      statements.unsafe<postgres.Row[]>(text, parameters, fixedText);
    try {
      return await run();
    } catch (error) {
      if (
        signal?.aborted === true ||
        !(error instanceof postgres.PostgresError && error.code === '57014')
      )
        throw error;
      return await run();
    }
  }

  // The key of the table is (scope, name, n), so a file the scope holds
  // keeps its chunk 0, and the insert does nothing.
  protected override async insert(
    session: PostgresSession,
    scope: string,
    name: string,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    await this.#query(
      session,
      `INSERT INTO ${table} ("scope", "name", "n", "bytes") VALUES ($1, $2, 0, $3) ON CONFLICT ("scope", "name", "n") DO NOTHING`,
      [scope, name, Buffer.from(bytes)],
      signal,
    );
  }

  protected override async write(
    session: PostgresSession,
    scope: string,
    name: string,
    n: number,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    await this.#query(
      session,
      `INSERT INTO ${table} ("scope", "name", "n", "bytes") VALUES ($1, $2, $3, $4)`,
      [scope, name, n, Buffer.from(bytes)],
      signal,
    );
  }

  protected override async rename(
    session: PostgresSession,
    scope: string,
    from: string,
    to: string,
    signal: AbortSignal,
  ): Promise<void> {
    await this.#query(
      session,
      `UPDATE ${table} SET "name" = $3 WHERE "scope" = $1 AND "name" = $2 AND NOT EXISTS (SELECT 1 FROM ${table} WHERE "scope" = $1 AND "name" = $3)`,
      [scope, from, to],
      signal,
    );
  }

  protected override async remove(
    session: PostgresSession,
    scope: string,
    names: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await this.#query(
      session,
      `DELETE FROM ${table} WHERE "scope" = $1 AND "name" IN (SELECT jsonb_array_elements_text($2::text::jsonb))`,
      [scope, JSON.stringify(names)],
      signal,
    );
  }

  protected override async names(
    session: PostgresSession,
    scope: string,
    signal: AbortSignal | undefined,
  ): Promise<readonly string[]> {
    return (
      await this.#query(
        session,
        `SELECT DISTINCT "name" FROM ${table} WHERE "scope" = $1`,
        [scope],
        signal,
      )
    ).map(({ name }) => String(name));
  }

  protected override async read(
    session: PostgresSession,
    scope: string,
    name: string,
    n: number,
    length: number,
    signal: AbortSignal | undefined,
  ): Promise<Uint8Array | undefined> {
    const [row] = await this.#query(
      session,
      `SELECT substring("bytes" FROM 1 FOR $4::int) AS "bytes" FROM ${table} WHERE "scope" = $1 AND "name" = $2 AND "n" = $3`,
      [scope, name, n, length],
      signal,
    );
    if (row === undefined) return undefined;
    if (!(row.bytes instanceof Uint8Array))
      throw new TypeError(`Chunk ${n} of stored file ${name} is not BYTEA`);
    return row.bytes;
  }

  override failureType(error: unknown): FailureType {
    return failureType(error);
  }
}
