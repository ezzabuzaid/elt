import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import {
  type Claim,
  type NumberedStore,
  type Numbering,
  numbering,
} from '@eltjs/elt';

import { takeLock } from './sql-server-connection.ts';
import { quote } from './sql-server-identifiers.ts';
import { holdClaimAndLock } from './sql-server-lineage.ts';
import { marts, warehouse } from './sql-server-schemas.ts';
import { SqlServerSetupError } from './sql-server-setup-error.ts';
import { commits, epochs, loads } from './sql-server-warehouse.ts';

// How a SQL Server database names itself in the reasons of its positions.
export const sqlServerDatabase: NumberedStore = {
  engine: 'SQL Server',
  noun: 'database',
};

// What writes a load: a connection's pass, or a refresh of a derived dataset.
export type LoadOwner =
  | { readonly connector: string }
  | { readonly dataset: string; readonly claim: Claim };

function owned(owner: LoadOwner): readonly ['connector' | 'dataset', string] {
  return 'connector' in owner
    ? ['connector', owner.connector]
    : ['dataset', owner.dataset];
}

// Refuses a database that the destination cannot load or read as ADR 0010
// says: an engine older than SQL Server 2025 has no VECTOR and no JSON type,
// and a database that keeps no row versions makes readers wait for a load
// and refuses a SNAPSHOT transaction. Any user of the database can read its
// row of sys.databases. Gives whether the database is an Azure SQL Database.
export async function requireRowVersions(
  connection: SqlServerQueryable,
): Promise<{ readonly name: string; readonly azure: boolean }> {
  const [setup] = await connection.query(
    `SELECT CAST(SERVERPROPERTY('EngineEdition') AS int) AS [edition], CAST(SERVERPROPERTY('ProductMajorVersion') AS int) AS [major],
       CAST([is_read_committed_snapshot_on] AS int) AS [committed_snapshot], CAST([snapshot_isolation_state] AS int) AS [snapshot], DB_NAME() AS [name]
     FROM sys.databases WHERE [database_id] = DB_ID()`,
    {},
  );
  const name = String(setup?.name);
  // Azure SQL Database (5) and Managed Instance (8) report version 12 but run
  // the current engine.
  const azure = setup?.edition === 5;
  if (!azure && setup?.edition !== 8 && Number(setup?.major) < 17)
    throw new SqlServerSetupError(
      `Database ${name} runs SQL Server ${String(setup?.major)}; the SQL Server destination needs SQL Server 2025 (17.x), Azure SQL Database or Azure SQL Managed Instance`,
    );
  const statements = [
    ...(setup?.snapshot === 1
      ? []
      : [`ALTER DATABASE ${quote(name)} SET ALLOW_SNAPSHOT_ISOLATION ON`]),
    ...(setup?.committed_snapshot === 1
      ? []
      : [
          `ALTER DATABASE ${quote(name)} SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE`,
        ]),
  ];
  if (statements.length > 0)
    throw new SqlServerSetupError(
      `Database ${name} keeps no row versions for readers, so they would wait for each load; run ${statements.join('; ')}`,
    );
  return { name, azure };
}

// Refuses a database that the destination cannot load, and gives the mark of
// the copy of the database: the recovery fork of SQL Server, which each
// restore changes and a restart does not; Azure SQL Database has no such
// view, so there each value of sys.databases that a restore changes.
export async function databaseCopy(
  connection: SqlServerQueryable,
): Promise<string> {
  const { name, azure } = await requireRowVersions(connection);
  const [copy] = await connection.query(
    azure
      ? `SELECT CONCAT([database_id], N' ', CONVERT(nvarchar(30), [create_date], 126), N' ', [physical_database_name]) AS [mark] FROM sys.databases WHERE [database_id] = DB_ID()`
      : 'SELECT CONVERT(nvarchar(36), [recovery_fork_guid]) AS [mark] FROM sys.database_recovery_status WHERE [database_id] = DB_ID()',
    {},
  );
  if (typeof copy?.mark !== 'string')
    throw new TypeError(`Database ${name} gave no mark of its copy`);
  return copy.mark;
}

// Gives the database its epoch unless it has one, and a new epoch when the
// database is another copy than the one that numbered it, such as one
// restored from a backup. A declaration holds no rows, so the first load
// writes the row, as Delta Lake writes the id of a table in the metaData of
// its first commit; before it, the database has no numbering, as
// readNumbering tells. The read of the row takes an update lock and holds it,
// so of two first loads at once the second waits and finds the row, and of
// two loads that find a new copy at once only one changes the epoch.
export async function giveEpoch(
  connection: SqlServerQueryable,
  mark: string,
): Promise<void> {
  await connection.query(
    `INSERT INTO ${epochs} ([id], [epoch], [mark])
       SELECT 1, CONVERT(nvarchar(36), NEWID()), @mark WHERE NOT EXISTS (SELECT 1 FROM ${epochs} WITH (UPDLOCK, HOLDLOCK));
     UPDATE ${epochs} SET [epoch] = CONVERT(nvarchar(36), NEWID()), [mark] = @mark WHERE [id] = 1 AND [mark] <> @mark;`,
    { mark },
  );
}

/**
 * Lets the database user or role `role` read the positions and the readings
 * of the database with its own session: SELECT on the numbering, and nothing
 * else of _warehouse. A grant is the host's, as the users are: the host calls
 * it after each apply of the warehouse declaration, since an apply that
 * rebuilds a table drops its grants.
 */
export async function grantReading(
  session: Pick<SqlServerQueryable, 'query'>,
  role: string,
): Promise<void> {
  if (typeof role !== 'string' || !role || role.length > 128)
    throw new TypeError(`Invalid reader role: ${JSON.stringify(role)}`);
  await session.query(
    `GRANT SELECT ON ${epochs} TO ${quote(role)}; GRANT SELECT ON ${commits} TO ${quote(role)}; GRANT SELECT ON ${loads} TO ${quote(role)}`,
    {},
  );
}

// Records a load of owner that opens at openedAt, and gives its id. A load of
// the same owner that is still open is one whose process ended during it:
// the new load closes it. The UPDATE that closes it reads each row of
// _elt_loads with an update lock, as an nvarchar(max) owner has no index, so
// two opens that each held the row they inserted would wait for each other
// until SQL Server killed one (error 1205). The open takes the lock of
// _elt_loads before it inserts, so two opens run one at a time. A dataset
// compares as in committedSince, and the open checks its claim first, so it never
// closes the load of the run that took the dataset.
export async function openLoad(
  connection: SqlServerQueryable,
  owner: LoadOwner,
  openedAt: Date,
): Promise<string> {
  const [column, name] = owned(owner);
  const lock = `${warehouse}._elt_loads`;
  const [load] = await connection.transaction(async (transaction) => {
    if ('claim' in owner)
      await holdClaimAndLock(
        transaction,
        owner.claim,
        `${marts}.${owner.dataset}`,
        lock,
      );
    else await takeLock(transaction, lock);
    return transaction.query(
      `DECLARE @load table ([id] bigint);
       INSERT INTO ${loads} ([${column}], [opened_at]) OUTPUT inserted.[id] INTO @load VALUES (@name, CAST(@at AS datetimeoffset(3)));
       UPDATE ${loads} SET [closed_at] = CAST(@at AS datetimeoffset(3))
         WHERE [${column}]${'claim' in owner ? ' COLLATE DATABASE_DEFAULT' : ''} = @name AND [closed_at] IS NULL AND [id] <> (SELECT [id] FROM @load);
       SELECT CONVERT(nvarchar(20), [id]) AS [id] FROM @load;`,
      { name, at: openedAt.toISOString() },
    );
  });
  if (typeof load?.id !== 'string')
    throw new Error('The load was not recorded');
  return load.id;
}

export async function closeLoad(
  connection: SqlServerQueryable,
  load: string,
  closedAt: Date,
): Promise<void> {
  await connection.query(
    `UPDATE ${loads} SET [closed_at] = CAST(@at AS datetimeoffset(3)) WHERE [id] = CAST(@load AS bigint) AND [closed_at] IS NULL`,
    { load, at: closedAt.toISOString() },
  );
}

// Whether no later load of its owner closed load. The transaction that asks
// holds a shared lock on the row of an open one until it ends, so no close runs
// beside it.
export async function isOpen(
  connection: SqlServerQueryable,
  load: string,
): Promise<boolean> {
  const [open] = await connection.query(
    `SELECT 1 AS [open] FROM ${loads} WITH (HOLDLOCK, ROWLOCK) WHERE [id] = CAST(@load AS bigint) AND [closed_at] IS NULL`,
    { load },
  );
  return open !== undefined;
}

// Whether a load of the dataset that the parameter dataset names committed
// after the number of the parameter since, as a condition of a statement. The
// column compares by code points, but OBJECT_ID finds the table by the collation
// of the database, so a program that spells the name in another case writes the
// same table. The optimizer cannot estimate the collated comparison and reads
// every load for it, so the join order is fixed: each load that committed after
// since, once, then its name.
export const committedSince = (dataset: string, since: string) =>
  `EXISTS (SELECT 1 FROM (SELECT DISTINCT [load] FROM ${commits} WHERE [number] > CAST(CAST(${since} AS bigint) AS binary(8))) AS c INNER LOOP JOIN ${loads} AS l ON l.[id] = c.[load] WHERE l.[dataset] COLLATE DATABASE_DEFAULT = ${dataset})`;

// Inserts the commit row of a commit of load, as the first write of its
// transaction, and gives its rowversion, the number of the commit. A load
// that a later load of its owner closed has ended, and a commit after its end
// would move a position that readers were already given: the commit holds a
// shared lock on the row of its load, so a close that runs at the same time
// waits for the commit.
export async function commitNumber(
  connection: SqlServerQueryable,
  { load, owner }: { load: string; owner: LoadOwner },
  committedAt: Date,
  retention: Temporal.Duration,
): Promise<number> {
  if (!(await isOpen(connection, load)))
    throw new Error(
      'connector' in owner
        ? `A later load of connection ${owner.connector} closed this load, so it cannot commit; a connection runs one pass at a time`
        : `A later refresh of dataset ${owner.dataset} closed this one, so it cannot commit; a dataset refreshes one at a time`,
    );
  const [taken] = await connection.query(
    `INSERT INTO ${commits} ([load], [committed_at]) OUTPUT CONVERT(nvarchar(20), CAST(inserted.[number] AS bigint)) AS [number] VALUES (CAST(@load AS bigint), CAST(@at AS datetimeoffset(3)))`,
    { load, at: committedAt.toISOString() },
  );
  if (typeof taken?.number !== 'string')
    throw new Error('No commit number was taken');
  await retain(connection, committedAt, retention);
  return Number(taken.number);
}

// Takes back the commit row of a commit that changed no row, before it
// commits: its number is a gap, as the number of a commit that rolled back
// is, so no reader sees a position that changed nothing.
export async function forgetCommit(
  connection: SqlServerQueryable,
  number: number,
): Promise<void> {
  await connection.query(
    `DELETE FROM ${commits} WHERE [number] = CAST(CAST(@number AS bigint) AS binary(8))`,
    { number: String(number) },
  );
}

// Applies the retention inside a commit's transaction, as elt-postgresql
// does: the newest position whose commit is older than the window becomes
// min_valid, and the numbering then keeps no commit before it and no closed
// load left with none. min_valid only moves forward, as commits of other
// connections run at the same time. A commit that waited here for a row that
// another commit or an open holds, while that one waited for this commit's
// row of _elt_epoch or a load it deletes, would deadlock (ADR 0009): the
// DELETE of the commits seeks the rowversion, so it reads no commit after
// min_valid, and the DELETE of the loads skips each row that another
// transaction holds, which a later retention deletes.
async function retain(
  connection: SqlServerQueryable,
  at: Date,
  retention: Temporal.Duration,
): Promise<void> {
  const cutoff = new Date(at.getTime() - retention.total('milliseconds'));
  const [row] = await connection.query(
    `SELECT CONVERT(nvarchar(20), (SELECT ISNULL(MAX(CAST([number] AS bigint)), 0) FROM ${commits} WHERE [committed_at] < CAST(@cutoff AS datetimeoffset(3)))) AS [older],
       CONVERT(nvarchar(20), [min_valid]) AS [min_valid]
     FROM ${epochs}`,
    { cutoff: cutoff.toISOString() },
  );
  if (row === undefined) return;
  const older = Number(row.older);
  const kept = Number(row.min_valid);
  if (older <= kept) return;
  const expired = (await numberingIn(connection, older))?.ends.at(-1);
  if (expired === undefined || expired <= kept) return;
  await connection.query(
    `UPDATE ${epochs} SET [min_valid] = CAST(@expired AS bigint), [expired_by] = N'retention' WHERE [min_valid] < CAST(@expired AS bigint);
     IF @@ROWCOUNT > 0
     BEGIN
       DELETE FROM ${commits} WHERE [number] < CAST(CAST(@expired AS bigint) AS binary(8));
       DELETE FROM ${loads} WITH (READPAST) WHERE [closed_at] IS NOT NULL AND NOT EXISTS (SELECT 1 FROM ${commits} AS c WHERE c.[load] = ${loads}.[id]);
     END;`,
    { expired: String(expired) },
  );
}

// The oldest commit that a reading can read as of, inside the transaction
// connection runs in.
export async function minValid(
  connection: SqlServerQueryable,
): Promise<number> {
  const [row] = await connection.query(
    `SELECT CONVERT(nvarchar(20), [min_valid]) AS [min_valid] FROM ${epochs}`,
    {},
  );
  return Number(row?.min_valid ?? 0);
}

// The number of a change that is a load of one commit, such as a clear,
// taken inside the caller's transaction: the load opens, commits and closes
// in it. It is not a pass, so it leaves the open loads of its connector open.
export async function commitOnce(
  connection: SqlServerQueryable,
  connector: string,
  at: Date,
  retention: Temporal.Duration,
): Promise<number> {
  const [load] = await connection.query(
    `INSERT INTO ${loads} ([connector], [opened_at]) OUTPUT CONVERT(nvarchar(20), inserted.[id]) AS [id] VALUES (@connector, CAST(@at AS datetimeoffset(3)))`,
    { connector, at: at.toISOString() },
  );
  if (typeof load?.id !== 'string')
    throw new Error('The load was not recorded');
  const number = await commitNumber(
    connection,
    { load: load.id, owner: { connector } },
    at,
    retention,
  );
  await closeLoad(connection, load.id, at);
  return number;
}

// Makes each position before the commit changedIn expire, inside that
// commit, for by: a change of type that is not a widening, or a clear that
// forgets the rows it removes.
export async function expireBefore(
  connection: SqlServerQueryable,
  changedIn: number,
  by: 'type' | 'clear',
): Promise<void> {
  await connection.query(
    `UPDATE ${epochs} SET [min_valid] = CAST(@changed AS bigint), [expired_by] = @by WHERE [min_valid] < CAST(@changed AS bigint)`,
    { changed: String(changedIn), by },
  );
}

// The numbering as the transaction that connection runs in sees it, with
// settled taken before its snapshot.
export async function numberingIn(
  connection: SqlServerQueryable,
  settled: number,
): Promise<Numbering | null> {
  const [row] = await connection.query(
    `SELECT [epoch], CONVERT(nvarchar(20), [min_valid]) AS [min_valid], [expired_by] FROM ${epochs}`,
    {},
  );
  if (row === undefined) return null;
  const spans = await connection.query(
    `SELECT CONVERT(nvarchar(20), MIN(CAST(c.[number] AS bigint))) AS [first],
       CASE WHEN l.[closed_at] IS NULL THEN NULL ELSE CONVERT(nvarchar(20), MAX(CAST(c.[number] AS bigint))) END AS [last]
     FROM ${commits} AS c JOIN ${loads} AS l ON l.[id] = c.[load]
     GROUP BY l.[id], l.[closed_at]`,
    {},
  );
  const { expired_by: expiredBy } = row;
  return numbering({
    epoch: String(row.epoch),
    minValid: Number(row.min_valid),
    expiredBy:
      expiredBy === 'retention' || expiredBy === 'type' || expiredBy === 'clear'
        ? expiredBy
        : null,
    settled,
    spans: spans.map(({ first, last }) => ({
      first: Number(first),
      last: last === null ? null : Number(last),
    })),
  });
}

// The high-water mark: MIN_ACTIVE_ROWVERSION() is the lowest number that a
// transaction still holds, so each number below it is settled, and a
// snapshot that begins after the read sees each commit at or below the mark
// (ADR 0002). Null when the database has no numbering.
export async function settledMark(
  connection: SqlServerQueryable,
): Promise<number | null> {
  const [mark] = await connection.query(
    `SELECT CONVERT(nvarchar(20), CAST(MIN_ACTIVE_ROWVERSION() AS bigint) - 1) AS [settled], CASE WHEN OBJECT_ID(N'${epochs}', N'U') IS NULL THEN 0 ELSE 1 END AS [made]`,
    {},
  );
  return mark?.made === 1 ? Number(mark.settled) : null;
}

// When the commit number was made, and the newest commit, as the transaction
// that connection runs in sees them; undefined for a number of no commit.
export async function committedAt(
  connection: SqlServerQueryable,
  number: number,
): Promise<{ readonly at: Date; readonly newest: number } | undefined> {
  const [row] = await connection.query(
    `SELECT [committed_at] AS [at], (SELECT CONVERT(nvarchar(20), MAX(CAST([number] AS bigint))) FROM ${commits}) AS [newest]
     FROM ${commits} WHERE [number] = CAST(CAST(@number AS bigint) AS binary(8))`,
    { number: String(number) },
  );
  if (row === undefined) return undefined;
  if (!(row.at instanceof Date))
    throw new TypeError(`Commit ${number} gave no time`);
  return { at: row.at, newest: Number(row.newest) };
}

// The numbering in a SNAPSHOT transaction of its own, with the high-water
// mark read before it.
export async function readNumbering(
  queryable: SqlServerQueryable,
): Promise<Numbering | null> {
  const settled = await settledMark(queryable);
  if (settled === null) return null;
  return queryable.transaction((snapshot) => numberingIn(snapshot, settled), {
    isolationLevel: 'snapshot',
  });
}
