import { quoteIdentifier } from '@zukhruf/sql/postgres';
import postgres from 'postgres';

import type { ReaderRelation } from '@eltjs/elt';

import { identifier } from './identifier.ts';
import { rebindDependents } from './postgres-dependents.ts';
import { inMarts, marts } from './postgres-schemas.ts';
import {
  type Queries,
  Stopping,
  fixedText,
  lockSchema,
} from './postgres-session.ts';

export type PostgresView = ReaderRelation & { readonly query: string };

function text(value: string, what: string): void {
  if (
    typeof value !== 'string' ||
    !value.trim() ||
    value.includes('\0') ||
    !value.isWellFormed()
  )
    throw new TypeError(`Invalid ${what}`);
}

// Refuses, with no I/O, a view that Postgres cannot hold as it is declared.
export function checkView(view: PostgresView): void {
  identifier(view.name, 'view name');
  text(view.query, 'view query');
  text(view.description, 'view description');
  for (const [column, description] of Object.entries(view.columns)) {
    identifier(column, 'column name');
    text(description, 'column description');
  }
}

// Publishes ordinary views and their descriptions in a caller-owned
// transaction, in marts, where the bare names of their queries are found
// too. Supply trusted SQL, and list dependencies before dependents. A view
// whose stored definition is the one its query makes stays as it is, with
// its OID, so a publication that changes nothing changes no view; the others
// are made again, and the views that read them read the new ones (ADR 0006).
// Each statement stops when signal aborts (elt ADR 0050).
export async function publishPostgresViews(
  sql: postgres.TransactionSql,
  views: readonly PostgresView[],
  signal: AbortSignal | undefined,
): Promise<void> {
  const names = new Set<string>();
  for (const view of views) {
    checkView(view);
    if (names.has(view.name)) throw new TypeError('Duplicate view names');
    names.add(view.name);
  }
  if (views.length === 0) return;

  // A failed definition restores every replaced view, even if the caller
  // catches the error and continues its transaction.
  await sql.savepoint(async (transaction) => {
    const stopping = new Stopping(transaction, signal);
    await lockSchema(stopping, marts);
    await stopping.unsafe(
      `CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(marts)}`,
    );
    const [{ path } = { path: '' }] = await stopping.unsafe<{ path: string }[]>(
      "SELECT current_setting('search_path') AS path",
    );
    await stopping.unsafe(
      "SELECT set_config('search_path', $1, true)",
      [quoteIdentifier(marts)],
      fixedText,
    );
    const changed: PostgresView[] = [];
    for (const view of views)
      if (!(await stored(transaction, view, signal))) changed.push(view);
    if (changed.length > 0)
      await rebindDependents(
        stopping,
        changed.map(({ name }) => inMarts(name)),
        async () => {
          for (const view of changed.toReversed())
            await stopping.unsafe(`DROP VIEW IF EXISTS ${inMarts(view.name)}`);
          for (const view of changed) {
            const relation = inMarts(view.name);
            // Extended protocol accepts one statement, so a query cannot
            // append DDL.
            await stopping.unsafe(`CREATE VIEW ${relation} AS ${view.query}`, {
              simple: false,
            });
            const columns = await stopping.unsafe<{ name: string }[]>(
              `SELECT attname AS name FROM pg_attribute
              WHERE attrelid = to_regclass($1)
                AND attnum > 0 AND NOT attisdropped ORDER BY attnum`,
              [relation],
              fixedText,
            );
            if (
              columns.length !== Object.keys(view.columns).length ||
              columns.some(({ name }) => !Object.hasOwn(view.columns, name))
            )
              throw new TypeError(
                `View ${relation} must describe exactly its output columns: ${columns.map(({ name }) => name).join(', ')}`,
              );
          }
        },
      );
    for (const view of views) await describe(stopping, view);
    await stopping.unsafe(
      "SELECT set_config('search_path', $1, true)",
      [path],
      fixedText,
    );
  });
}

// Whether the view in marts has the definition that its query makes now. The
// query is made as a TEMP view, which the savepoint takes back, because
// Postgres keeps a view's definition as it normalizes it, not as its text. A
// query that Postgres refuses counts as changed, so the publication fails with
// its error. The statements in the savepoint are its own, so the failure they
// expect does not fail the transaction around it; each stops when signal
// aborts.
async function stored(
  sql: postgres.TransactionSql,
  view: PostgresView,
  signal: AbortSignal | undefined,
): Promise<boolean> {
  const relation = inMarts(view.name);
  const [existing] = await new Stopping(sql, signal).unsafe<
    { definition: string | null }[]
  >(
    `SELECT CASE WHEN c.relkind = 'v' THEN pg_get_viewdef(c.oid) END AS definition
    FROM pg_class c WHERE c.oid = to_regclass($1)`,
    [relation],
    fixedText,
  );
  if (existing?.definition == null) return false;
  return await sql.savepoint(async (candidate) => {
    const statements = new Stopping(candidate, signal);
    try {
      // Extended protocol accepts one statement, so a query cannot append
      // DDL.
      await statements.unsafe(
        `CREATE TEMP VIEW "_elt_candidate" AS ${view.query}`,
        { simple: false },
      );
      const [made] = await statements.unsafe<{ definition: string }[]>(
        `SELECT pg_get_viewdef('pg_temp."_elt_candidate"'::regclass) AS definition`,
      );
      return made?.definition === existing.definition;
    } catch (error) {
      if (error instanceof postgres.PostgresError) return false;
      throw error;
    } finally {
      await candidate.rollback();
    }
  });
}

// COMMENT cannot bind values; Postgres quotes names and text itself.
async function describe(sql: Queries, view: PostgresView): Promise<void> {
  const comments = await sql.unsafe<{ statement: string }[]>(
    `SELECT format('COMMENT ON VIEW %I.%I IS %L', $1::text, $2::text, $3::text) AS statement
    WHERE obj_description(to_regclass(format('%I.%I', $1::text, $2::text)), 'pg_class')
      IS DISTINCT FROM $3::text
    UNION ALL
    SELECT format('COMMENT ON COLUMN %I.%I.%I IS %L', $1::text, $2::text, c.key, c.value)
    FROM jsonb_each_text($4::text::jsonb) AS c
    JOIN pg_attribute a ON a.attrelid = to_regclass(format('%I.%I', $1::text, $2::text))
      AND a.attname = c.key
    WHERE col_description(a.attrelid, a.attnum) IS DISTINCT FROM c.value`,
    [marts, view.name, view.description, JSON.stringify(view.columns)],
    fixedText,
  );
  for (const { statement } of comments) await sql.unsafe(statement);
}

// Removes a view, its comments and each view over it, in the lock of marts,
// as dbt drops a model's relation (`drop view if exists ... cascade`): a view
// of the pipeline over it waits or is made again by its own refresh, and a
// view that someone made over it is gone. Each statement stops when signal
// aborts (elt ADR 0050).
export async function withdrawPostgresView(
  sql: postgres.TransactionSql,
  name: string,
  signal: AbortSignal | undefined,
): Promise<void> {
  const stopping = new Stopping(sql, signal);
  await lockSchema(stopping, marts);
  await stopping.unsafe(`DROP VIEW IF EXISTS ${inMarts(name)} CASCADE`);
}
