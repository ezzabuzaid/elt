import { randomUUID } from 'node:crypto';

import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { ReaderRelation } from '@eltjs/elt';

import { takeLock, waitingAtMost } from './sql-server-connection.ts';
import { refreshDependents } from './sql-server-dependents.ts';
import { TargetDescriptions } from './sql-server-descriptions.ts';
import { inMarts, marts } from './sql-server-schemas.ts';

export type SqlServerView = ReaderRelation & { readonly query: string };

// Publishes views and their descriptions in marts, inside the caller's
// transaction, under the lock of marts, which the host's warehouse declares.
// A view whose stored definition is the text its query makes stays as
// it is; the others are made again in place, so each keeps its object and
// its grants, and the views over each one that are not in views read its
// new columns (ADR 0006). A view made again must have exactly the columns
// that it describes; the descriptions of the columns a view does not have
// yet, such as a view over * before its table takes a new column, wait for
// a later publication. Supply trusted SQL, and list dependencies before
// dependents.
export async function publishViews(
  connection: SqlServerQueryable,
  views: readonly SqlServerView[],
): Promise<void> {
  await takeLock(connection, marts);
  for (const view of views) {
    const relation = inMarts(view.name);
    const changed = !(await stored(connection, relation, view.query));
    // CREATE VIEW must be the only statement of its batch.
    if (changed)
      await refreshDependents(
        connection,
        {
          roots: [relation],
          views: views.map(({ name }) => inMarts(name)),
          changed: relation,
        },
        async () => {
          await connection.query(
            `CREATE OR ALTER VIEW ${relation} AS ${view.query}`,
            {},
          );
        },
      );
    const columns = (
      await connection.query(
        'SELECT [name] FROM sys.columns WHERE [object_id] = OBJECT_ID(@view) ORDER BY [column_id]',
        { view: relation },
      )
    ).map(({ name }) => String(name));
    if (
      changed &&
      (columns.length !== Object.keys(view.columns).length ||
        columns.some((name) => !Object.hasOwn(view.columns, name)))
    )
      throw new TypeError(
        `View ${relation} must describe exactly its output columns: ${columns.join(', ')}`,
      );
    await new TargetDescriptions(
      view.description,
      Object.fromEntries(
        Object.entries(view.columns).filter(([name]) => columns.includes(name)),
      ),
    ).write(connection, 'VIEW', marts, view.name);
  }
}

// Whether the view in marts has the definition that query makes. SQL Server
// keeps the text of the statement that made the view, with CREATE OR ALTER
// VIEW kept as CREATE   VIEW (probe of 2026-11-20), so the comparison skips
// the words before the name.
async function stored(
  connection: SqlServerQueryable,
  relation: string,
  query: string,
): Promise<boolean> {
  const [view] = await connection.query(
    "SELECT OBJECT_DEFINITION(OBJECT_ID(@view, N'V')) AS [definition]",
    { view: relation },
  );
  return (
    typeof view?.definition === 'string' &&
    view.definition.replace(/^CREATE\s+(?:OR\s+ALTER\s+)?VIEW\s+/i, '') ===
      `${relation} AS ${query}`
  );
}

// The relations that a query reads as a view of marts, schema-qualified: those
// that it names, and those below a view or a function that none of made is,
// since no dataset stands for it. names has those that it names, and those below
// a view or a function that neither made nor recorded is, as a dataset that the
// database recorded stands for itself. Undefined when SQL Server cannot tell all of
// them: the query reads another database, a synonym, an object whose text the
// login cannot see, or a table that reads more than its rows, by a computed
// column or a security policy. So it is when a bare name finds a table of dbo
// while the one of marts, which a dataset makes, is not there yet.
// The query is made as a view with a name of its own, as two sessions that
// make one name wait for each other. One batch makes it, reads its references
// and takes it back, so nothing holds its locks while the client is away. It
// waits for no lock (error 1222): a question that waited 250 ms at most made
// loads the victims of deadlocks with it (probe of 2026-12-26). queryable is
// outside any transaction.
export async function readRelations(
  queryable: SqlServerQueryable,
  {
    query,
    made,
    recorded,
  }: {
    query: string;
    made: readonly string[];
    recorded: readonly string[];
  },
  signal: AbortSignal | undefined,
): Promise<
  | { readonly relations: readonly string[]; readonly names: readonly string[] }
  | undefined
> {
  const candidate = inMarts(`_elt_candidate_${randomUUID()}`);
  const read = await waitingAtMost(0, queryable).query(
    `BEGIN TRANSACTION;
     EXEC sys.sp_executesql @create;
     DECLARE @read TABLE ([id] int, [name] nvarchar(257), [kind] varchar(4), [round] int, [direct] bit);
     DECLARE @round int = 0;
     INSERT @read VALUES (OBJECT_ID(@candidate), N'', 'code', @round, 1);
     WHILE @@ROWCOUNT > 0
     BEGIN
       SET @round += 1;
       INSERT @read
       SELECT DISTINCT o.[object_id], n.[name], CASE
         WHEN n.[name] IN (SELECT [value] COLLATE DATABASE_DEFAULT FROM OPENJSON(@made)) THEN 'end'
         WHEN d.[referenced_schema_name] IS NULL AND N'${marts}.' + o.[name] IN (SELECT [value] COLLATE DATABASE_DEFAULT FROM OPENJSON(@made)) THEN NULL
         WHEN o.[type] = 'U' AND NOT EXISTS (SELECT 1 FROM sys.tables AS t WHERE t.[object_id] = o.[object_id] AND t.[is_external] = 1)
           AND NOT EXISTS (SELECT 1 FROM sys.computed_columns AS c WHERE c.[object_id] = o.[object_id] AND COLUMNPROPERTY(c.[object_id], c.[name], 'UserDataAccess') = 1)
           AND NOT EXISTS (SELECT 1 FROM sys.security_predicates AS s WHERE s.[target_object_id] = o.[object_id]) THEN 'end'
         WHEN o.[type] IN ('V', 'IF', 'TF', 'FN') AND OBJECT_DEFINITION(o.[object_id]) IS NOT NULL THEN 'code'
       END, @round, n.[direct]
       FROM @read AS r
       CROSS APPLY sys.dm_sql_referenced_entities(QUOTENAME(OBJECT_SCHEMA_NAME(r.[id])) + N'.' + QUOTENAME(OBJECT_NAME(r.[id])), N'OBJECT') AS d
       LEFT JOIN sys.objects AS o ON o.[object_id] = d.[referenced_id] AND d.[referenced_class] = 1
         AND (d.[referenced_database_name] IS NULL OR d.[referenced_database_name] = DB_NAME())
       OUTER APPLY (SELECT SCHEMA_NAME(o.[schema_id]) + N'.' + o.[name] AS [name],
         IIF(r.[direct] = 1 AND r.[name] NOT IN (SELECT [value] COLLATE DATABASE_DEFAULT FROM OPENJSON(@recorded)), 1, 0) AS [direct]) AS n
       WHERE r.[round] = @round - 1 AND r.[kind] = 'code' AND d.[referenced_minor_id] = 0
         AND NOT EXISTS (SELECT 1 FROM @read AS s WHERE s.[id] = o.[object_id] AND s.[direct] = n.[direct]);
     END;
     ROLLBACK;
     SELECT [name], [kind], [direct] FROM @read WHERE [round] > 0;`,
    {
      create: `CREATE VIEW ${candidate} AS ${query}`,
      candidate,
      made: JSON.stringify(made),
      recorded: JSON.stringify(recorded),
    },
    { signal },
  );
  if (read.some(({ kind }) => kind === null)) return undefined;
  return {
    relations: read.map(({ name }) => String(name)),
    names: read
      .filter(({ direct }) => direct === true)
      .map(({ name }) => String(name)),
  };
}

// Removes the view marts.<name> and each view over it, deepest first, in a
// transaction of its own under the lock of marts, as elt-postgresql drops a
// view with CASCADE and dbt drops a model's relation: a view of the pipeline
// over it waits or is made again by its own refresh, and a view that someone
// made over it is gone. SQL Server keeps the dependency of a view by name, so
// a view over a dropped view would stay, and fail each read with error 4413.
// A View calls it when its inputs are gone. A member that keeps a base table
// in marts calls it when a view stands at the name of its table, such as the
// View that the host declared before the member, as dbt drops the relation of
// a model whose materialization changed. queryable is outside any
// transaction.
export async function withdrawView(
  queryable: SqlServerQueryable,
  name: string,
): Promise<void> {
  await queryable.transaction(async (transaction) => {
    await takeLock(transaction, marts);
    const readers = await transaction.query(
      `WITH [readers] AS (
         SELECT d.[referencing_id] AS [id], 1 AS [depth] FROM sys.sql_expression_dependencies AS d
         WHERE d.[referenced_id] = OBJECT_ID(@view, N'V')
         UNION ALL
         SELECT d.[referencing_id], r.[depth] + 1 FROM [readers] AS r
         JOIN sys.sql_expression_dependencies AS d ON d.[referenced_id] = r.[id]
       )
       SELECT QUOTENAME(OBJECT_SCHEMA_NAME([id])) + N'.' + QUOTENAME(OBJECT_NAME([id])) AS [view]
       FROM [readers] WHERE OBJECTPROPERTY([id], 'IsView') = 1
       GROUP BY [id] ORDER BY MAX([depth]) DESC`,
      { view: inMarts(name) },
    );
    for (const { view } of readers)
      await transaction.query(`DROP VIEW ${String(view)}`, {});
    await transaction.query(`DROP VIEW IF EXISTS ${inMarts(name)}`, {});
  });
}
