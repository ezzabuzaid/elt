import postgres from 'postgres';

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

// One session, closed however the work using it ends.
export class PostgresSession implements AsyncDisposable {
  readonly sql: postgres.Sql;

  constructor(url: string, applicationName: string) {
    this.sql = postgres(url, {
      max: 1,
      // postgres.js replaces a connection after 30 to 60 minutes by default,
      // which silently drops a session's TEMP stages and session locks.
      max_lifetime: null,
      query_timeout: statementLimit(url),
      onnotice: () => {},
      connection: { application_name: applicationName },
    });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.sql.end({ timeout: 5 });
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

// The advisory lock of a schema's DDL, as hashtextextended keys it.
const schemaKey = (schema: string) => `elt:${schema}`;

// Serializes, until the transaction ends, the DDL that makes a schema and the
// objects its loads, views and checkpoints share: Postgres refuses a second
// session's CREATE SCHEMA or CREATE TABLE of the same name with 23505.
export async function lockSchema(
  sql: postgres.ISql,
  schema: string,
): Promise<void> {
  await sql`SELECT pg_advisory_xact_lock(hashtextextended(${schemaKey(schema)}, 0))`;
}
