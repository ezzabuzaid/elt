import postgres from 'postgres';

import {
  type LineageRow,
  LineageStore,
  type RecordedLineage,
  lineageRow,
} from '@eltjs/elt';

import { postgresSession } from './postgres-checkpoint-session.ts';
import { identifiers, rawTable } from './postgres-identifiers.ts';
import { inMarts, marts, warehouse as schema } from './postgres-schemas.ts';
import { PostgresSession, type Queries, Stopping } from './postgres-session.ts';
import { derivedLineage, warehouse } from './postgres-warehouse.ts';

const raw = (relation: string) =>
  `${schema}.${rawTable(relation.slice(`${marts}.`.length))}`;

// One row for each dataset that the lineage or derived_status of the database
// knows, through marts, since a login that makes views there can lack a right to
// the tables. A relation has its schema, such as marts.lengths.
async function lineageRows(sql: Queries): Promise<LineageRow[]> {
  const rows = await sql.unsafe(
    `SELECT coalesce(l.dataset, s.dataset) AS dataset, s.kind, l.relations, l.reads, l.fingerprint
    FROM ${inMarts('derived_lineage')} l FULL JOIN ${inMarts('derived_status')} s ON s.dataset = l.dataset`,
  );
  const former = rows.some(({ relations }) => relations === null)
    ? await sql.unsafe(
        `SELECT n.nspname || '.' || c.relname AS name FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname IN ('${marts}', '${schema}')`,
      )
    : [];
  const key = (name: string) => identifiers.key(name);
  const stored = new Set(former.map(({ name }) => key(String(name))));
  return rows.map((row) => lineageRow(row, { raw, key, stored }));
}

// Each relation that a dataset which the database knows makes, in a question of
// its own; none before the host applied the warehouse (42P01, and 42703 for the
// one of an older elt), which a refresh refuses.
export async function recordedRelations(
  sql: postgres.TransactionSql,
  signal: AbortSignal | undefined,
): Promise<string[]> {
  try {
    const rows = await sql.savepoint((savepoint) =>
      lineageRows(new Stopping(savepoint, signal)),
    );
    return rows.flatMap(({ dataset, relations }) => relations ?? [dataset]);
  } catch (error) {
    if (
      error instanceof postgres.PostgresError &&
      (error.code === '42P01' || error.code === '42703')
    )
      return [];
    throw error;
  }
}

// The derived_lineage of a database, in a session of its own for each call.
export class PostgresLineage extends LineageStore {
  readonly #url: string;

  constructor(url: string) {
    super();
    this.#url = url;
    Object.freeze(this);
  }

  override async read(signal: AbortSignal | undefined): Promise<LineageRow[]> {
    await using session = new PostgresSession(this.#url, 'elt-derived');
    await warehouse.check(postgresSession(session.sql), { signal });
    return await lineageRows(new Stopping(session.sql, signal));
  }

  override async change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await using session = new PostgresSession(this.#url, 'elt-derived');
    await session.sql.begin(async (transaction) => {
      const sql = new Stopping(transaction, signal);
      await sql.unsafe(
        `LOCK TABLE ${derivedLineage} IN SHARE ROW EXCLUSIVE MODE`,
      );
      await sql.unsafe(
        `INSERT INTO ${derivedLineage} (dataset, relations, reads, fingerprint)
        SELECT dataset, relations, reads, fingerprint
        FROM jsonb_to_recordset($1::text::jsonb) AS r(dataset text, relations text[], reads text[], fingerprint text)
        ON CONFLICT (dataset) DO UPDATE SET relations = excluded.relations, reads = excluded.reads, fingerprint = excluded.fingerprint`,
        [JSON.stringify(next(await lineageRows(sql)))],
      );
    });
  }

  override key(name: string): string {
    return identifiers.key(name);
  }
}
