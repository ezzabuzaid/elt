import type { Transaction } from './postgres-load.ts';

// Each relation that a computed refresh looks up, by name: its oid, or null
// when it does not exist, and its columns.
type Relations = ReadonlyMap<
  string,
  { readonly oid: string | null; readonly columns: readonly string[] }
>;

// The oid and the columns of each of names, in one statement.
export async function relations(
  sql: Transaction,
  names: readonly string[],
): Promise<Relations> {
  const rows = await sql.unsafe<
    { name: string; oid: string | null; columns: string[] }[]
  >(
    `SELECT "r"."name", "c"."oid"::text AS "oid", ARRAY(SELECT "a"."attname"::text FROM pg_attribute AS "a" WHERE "a"."attrelid" = "c"."oid" AND "a"."attnum" > 0 AND NOT "a"."attisdropped" ORDER BY "a"."attnum") AS "columns" FROM jsonb_array_elements_text($1::text::jsonb) AS "r"("name") LEFT JOIN pg_class AS "c" ON "c"."oid" = to_regclass("r"."name")`,
    [sql.typed(JSON.stringify(names), 25)],
  );
  return new Map(
    rows.map(({ name, oid, columns }) => [name, { oid, columns }]),
  );
}
