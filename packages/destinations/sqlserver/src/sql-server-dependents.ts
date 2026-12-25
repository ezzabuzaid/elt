import {
  SqlServerError,
  type SqlServerQueryable,
} from '@zukhruf/sql/sqlserver';

// The errors of a change that a view WITH SCHEMABINDING stops: a rename of a
// table it reads (15336), a drop of one (3729), and a change or drop of a
// column it reads (4922, which the server sends after 5074, "The object is
// dependent on column", the number that @zukhruf/sql gives) (ADR 0006).
const boundNumbers = new Set([15336, 3729, 4922, 5074]);

// The errors of sp_refreshview for a view that no longer compiles over a
// change: a column it reads that the change dropped (207), a column it compares
// or passes that the change converted to a type the comparison (206), the
// operator (402) or the function (8116) does not take, and a column the change
// added under a name that another table of the view has, which the view reads
// (209) or lists (4506).
const compileNumbers = new Set([206, 207, 209, 402, 4506, 8116]);

// Runs change, which replaces or changes the roots, and then refreshes each
// view that reads one of them, directly or through other views, the
// shallowest first, so a view over * shows the new columns (ADR 0006).
// sql_expression_dependencies keeps a dependency by name, so it finds the
// views of a table that took the name of another. A table with a computed
// column depends on itself there, which the walk skips, or it would never end.
// A view that the change no longer fits, or one WITH SCHEMABINDING that stops
// it, fails the change with an error that names the view; the caller's
// transaction then keeps the tables as they were. Each root names a relation
// of the database; views skips the ones that change makes again itself. The
// views WITH SCHEMABINDING are read before the change: XACT_ABORT ON rolls the
// transaction back at the error, and @zukhruf/sql then refuses each later
// statement of the transaction with that error.
export async function refreshDependents(
  connection: SqlServerQueryable,
  { roots, views, changed }: Dependents,
  change: () => Promise<void>,
): Promise<void> {
  const bound = await connection.query(
    `SELECT DISTINCT QUOTENAME(OBJECT_SCHEMA_NAME(d.[referencing_id])) + N'.' + QUOTENAME(OBJECT_NAME(d.[referencing_id])) AS [view]
     FROM sys.sql_expression_dependencies AS d
     WHERE d.[is_schema_bound_reference] = 1 AND OBJECTPROPERTY(d.[referencing_id], 'IsView') = 1 AND d.[referenced_id] IN (SELECT OBJECT_ID([value]) FROM OPENJSON(@roots))
     ORDER BY [view]`,
    { roots: JSON.stringify(roots) },
  );
  try {
    await change();
  } catch (error) {
    // A 5074 of an index or a constraint on the column names no view.
    if (
      !(error instanceof SqlServerError && boundNumbers.has(error.number)) ||
      bound.length === 0
    )
      throw error;
    throw new TypeError(
      `${bound.map(({ view }) => String(view)).join(', ')} WITH SCHEMABINDING stops the change of ${changed}; drop the view or make it again without SCHEMABINDING: ${Error.isError(error) ? error.message : String(error)}`,
      { cause: error },
    );
  }
  const readers = await connection.query(
    `WITH [readers] AS (
       SELECT d.[referencing_id] AS [id], 1 AS [depth] FROM sys.sql_expression_dependencies AS d
       WHERE d.[referenced_id] IN (SELECT OBJECT_ID([value]) FROM OPENJSON(@roots)) AND d.[referencing_id] <> d.[referenced_id]
       UNION ALL
       SELECT d.[referencing_id], r.[depth] + 1 FROM [readers] AS r
       JOIN sys.sql_expression_dependencies AS d ON d.[referenced_id] = r.[id] AND d.[referencing_id] <> d.[referenced_id]
     )
     SELECT QUOTENAME(OBJECT_SCHEMA_NAME([id])) + N'.' + QUOTENAME(OBJECT_NAME([id])) AS [view]
     FROM [readers]
     WHERE OBJECTPROPERTY([id], 'IsView') = 1 AND [id] NOT IN (SELECT OBJECT_ID([value]) FROM OPENJSON(@views))
     GROUP BY [id] ORDER BY MAX([depth]), [view]`,
    { roots: JSON.stringify(roots), views: JSON.stringify(views) },
  );
  for (const { view } of readers)
    try {
      await connection.query('EXEC sp_refreshview @view', {
        view: String(view),
      });
    } catch (error) {
      // An error that is no fault of the view's SQL, such as a permission the
      // login lacks on the view (297) or a lock that outlasts the wait, is
      // thrown as it is.
      if (!(
        error instanceof SqlServerError && compileNumbers.has(error.number)
      ))
        throw error;
      throw new TypeError(
        `${String(view)} reads ${changed} and does not fit its change: ${Error.isError(error) ? error.message : String(error)}`,
        { cause: error },
      );
    }
}

// What a change replaces: the relations whose readers it refreshes, the views
// among them that it makes again itself, and the table it changes, which
// its errors name.
type Dependents = {
  readonly roots: readonly string[];
  readonly views: readonly string[];
  readonly changed: string;
};
