import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import { parsePosition, readingNumber } from '@eltjs/elt';
import type { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import {
  committedAt,
  numberingIn,
  requireRowVersions,
  settledMark,
  sqlServerDatabase,
} from './sql-server-numbering.ts';
import { now } from './sql-server-reader-view.ts';

/**
 * The database as of one position: `sql` is one SNAPSHOT transaction on a
 * connection of its own, and each reader view, and each view over one, shows
 * its target as it was at that position. Dispose it to end the transaction
 * and close the connection.
 */
export type SqlServerReading = {
  readonly sql: SqlServerQueryable;
  readonly position: string;
  // When the commit of the position was made.
  readonly at: Temporal.Instant;
} & AsyncDisposable;

// What the snapshot of a reading read: the position, or why it is expired.
type Read =
  | {
      readonly sql: SqlServerQueryable;
      readonly epoch: string;
      readonly number: number;
      readonly at: Date;
    }
  | { readonly expired: string };

// Reads the database as of the position, or as of its newest position. The
// high-water mark is read before the snapshot, so the snapshot sees each
// commit at or below it; one SNAPSHOT transaction then holds the snapshot
// that the numbering and every later read see, so a commit after the
// reading begins shows in none of them. The session context keeps the
// position as a read-only key, which each reader view reads and the reader
// cannot change: below the newest commit that the snapshot sees, the number
// of the position, and else now, as a session that sets none reads
// (ADR 0010). A session context value is a sql_variant, which holds no
// nvarchar(max), so the number goes as a bigint. The key outlives the
// transaction on its connection, which no pool resets, so each reading owns
// a data source of its own and closes it.
export async function readAsOf(
  database: SqlServerDatabase,
  position: string | undefined,
): Promise<SqlServerReading | { readonly expired: string }> {
  const asked =
    position === undefined
      ? undefined
      : parsePosition(position, sqlServerDatabase);
  await using stack = new AsyncDisposableStack();
  const dataSource = stack.use(database.dataSource());
  await requireRowVersions(dataSource);
  const settled = await settledMark(dataSource);
  if (settled === null) return { expired: 'No load has committed yet' };
  const { promise: ended, resolve: end }: PromiseWithResolvers<void> =
    Promise.withResolvers();
  const { promise: read, resolve: give } = Promise.withResolvers<Read>();
  const held = dataSource.transaction(
    async (snapshot) => {
      const at = await readIn(snapshot, settled, asked);
      give(at);
      if ('expired' in at) return;
      await ended;
      // A reading writes nothing, and a read of it that failed can have
      // doomed the transaction, whose commit would fail again with that
      // error: its end rolls the transaction back.
      throw new ReadingEnded();
    },
    { isolationLevel: 'snapshot' },
  );
  // held rejects before read resolves when a read of the snapshot fails.
  const at = await Promise.race([read, held.then(() => read)]);
  stack.defer(async () => {
    end();
    try {
      await held;
    } catch (error) {
      if (!(error instanceof ReadingEnded)) throw error;
    }
  });
  if ('expired' in at) return at;
  const owned = stack.move();
  return {
    sql: at.sql,
    position: `${at.epoch}:${at.number}`,
    at: Temporal.Instant.fromEpochMilliseconds(at.at.getTime()),
    [Symbol.asyncDispose]: () => owned.disposeAsync(),
  };
}

// The end of a reading, which rolls back its transaction.
class ReadingEnded extends Error {}

async function readIn(
  snapshot: SqlServerQueryable,
  settled: number,
  asked: ReturnType<typeof parsePosition> | undefined,
): Promise<Read> {
  const read = readingNumber(
    await numberingIn(snapshot, settled),
    asked,
    sqlServerDatabase,
    'the database',
  );
  if ('expired' in read) return read;
  const { epoch, number } = read;
  const commit = await committedAt(snapshot, number);
  if (commit === undefined)
    return {
      expired: `Position ${epoch}:${number} names no commit of the database`,
    };
  await snapshot.query(
    `DECLARE @position bigint = CAST(@number AS bigint);
     EXEC sp_set_session_context @key = N'elt.position', @value = @position, @read_only = 1;`,
    { number: number < commit.newest ? String(number) : now },
  );
  return { sql: snapshot, epoch, number, at: commit.at };
}
