import { DatabaseFiles, type FailureType } from '@eltjs/elt';

import { postgresSession } from './postgres-checkpoint-session.ts';
import { failureType } from './postgres-failure-type.ts';
import { PostgresSession, Stopping, fixedText } from './postgres-session.ts';
import { filesTable as table, warehouse } from './postgres-warehouse.ts';

// The files of a copy in the database of its destination, in
// _warehouse._elt_files, which readers of marts do not see (ADR 0010). Each
// statement is of fixed text, so the session prepares it once and each later
// run of it takes one round trip. Each stops with the signal of its operation
// (elt ADR 0050).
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
  // only. The next statement connects again.
  protected override async connect(): Promise<PostgresSession> {
    const session = new PostgresSession(this.#url, 'elt-files', {
      cancelTimeout: 1,
    });
    try {
      await warehouse.check(postgresSession(session.sql));
      return session;
    } catch (error) {
      await session[Symbol.asyncDispose]();
      throw error;
    }
  }

  // The key of the table is (scope, name, n), so a file the scope holds
  // keeps its chunk 0, and the insert does nothing.
  protected override async insert(
    { sql }: PostgresSession,
    scope: string,
    name: string,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    await new Stopping(sql, signal).unsafe(
      `INSERT INTO ${table} ("scope", "name", "n", "bytes") VALUES ($1, $2, 0, $3) ON CONFLICT ("scope", "name", "n") DO NOTHING`,
      [scope, name, Buffer.from(bytes)],
      fixedText,
    );
  }

  protected override async write(
    { sql }: PostgresSession,
    scope: string,
    name: string,
    n: number,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    await new Stopping(sql, signal).unsafe(
      `INSERT INTO ${table} ("scope", "name", "n", "bytes") VALUES ($1, $2, $3, $4)`,
      [scope, name, n, Buffer.from(bytes)],
      fixedText,
    );
  }

  protected override async rename(
    { sql }: PostgresSession,
    scope: string,
    from: string,
    to: string,
    signal: AbortSignal,
  ): Promise<void> {
    await new Stopping(sql, signal).unsafe(
      `UPDATE ${table} SET "name" = $3 WHERE "scope" = $1 AND "name" = $2 AND NOT EXISTS (SELECT 1 FROM ${table} WHERE "scope" = $1 AND "name" = $3)`,
      [scope, from, to],
      fixedText,
    );
  }

  protected override async remove(
    { sql }: PostgresSession,
    scope: string,
    names: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await new Stopping(sql, signal).unsafe(
      `DELETE FROM ${table} WHERE "scope" = $1 AND "name" IN (SELECT jsonb_array_elements_text($2::text::jsonb))`,
      [scope, JSON.stringify(names)],
      fixedText,
    );
  }

  protected override async names(
    { sql }: PostgresSession,
    scope: string,
    signal: AbortSignal | undefined,
  ): Promise<readonly string[]> {
    return (
      await new Stopping(sql, signal).unsafe(
        `SELECT "name" FROM ${table} WHERE "scope" = $1 AND "n" = 0`,
        [scope],
        fixedText,
      )
    ).map(({ name }) => String(name));
  }

  protected override async read(
    { sql }: PostgresSession,
    scope: string,
    name: string,
    n: number,
    length: number,
    signal: AbortSignal | undefined,
  ): Promise<Uint8Array | undefined> {
    const [row] = await new Stopping(sql, signal).unsafe(
      `SELECT substring("bytes" FROM 1 FOR $4::int) AS "bytes" FROM ${table} WHERE "scope" = $1 AND "name" = $2 AND "n" = $3`,
      [scope, name, n, length],
      fixedText,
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
