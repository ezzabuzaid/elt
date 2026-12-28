import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

// Each relation that a computed refresh looks up, by name: its identity, or
// null when it does not exist, and its columns.
type Relations = ReadonlyMap<
  string,
  { readonly identity: string | null; readonly columns: readonly string[] }
>;

// The identity of the row of sys.objects that alias names, or null when it has
// none: the object_id and the create_date of the relation, which one dropped
// and made again does not keep.
export const identityOf = (alias: string) =>
  `IIF(${alias}.[object_id] IS NULL, NULL, CONCAT(${alias}.[object_id], N' ', CONVERT(nvarchar(30), ${alias}.[create_date], 126)))`;

// The identity and the columns of each of names, in one statement.
export async function relations(
  connection: SqlServerQueryable,
  names: readonly string[],
  options: { readonly signal?: AbortSignal | undefined } = {},
): Promise<Relations> {
  const found = new Map<
    string,
    { readonly identity: string | null; readonly columns: string[] }
  >();
  for (const row of await connection.query(
    `SELECT r.[value] AS [name], ${identityOf('o')} AS [identity], c.[name] AS [column]
     FROM OPENJSON(@names) AS r
     LEFT JOIN sys.objects AS o ON o.[object_id] = OBJECT_ID(r.[value])
     LEFT JOIN sys.columns AS c ON c.[object_id] = o.[object_id]
     ORDER BY CAST(r.[key] AS int), c.[column_id]`,
    { names: JSON.stringify(names) },
    options,
  )) {
    const name = String(row.name);
    const relation = found.get(name) ?? {
      identity: typeof row.identity === 'string' ? row.identity : null,
      columns: [],
    };
    if (typeof row.column === 'string') relation.columns.push(row.column);
    found.set(name, relation);
  }
  return found;
}
