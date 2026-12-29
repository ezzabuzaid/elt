import postgres from 'postgres';

import {
  type LineageRow,
  LineageStore,
  type OpenLineage,
  type RecordedLineage,
  lineageRow,
} from '@eltjs/elt';

import { postgresSession } from './postgres-checkpoint-session.ts';
import { derivedLineage } from './postgres-claim.ts';
import { derivedStatus } from './postgres-derived-status.ts';
import { identifiers, rawTable } from './postgres-identifiers.ts';
import { inMarts, marts, warehouse as schema } from './postgres-schemas.ts';
import { PostgresSession, type Queries, Stopping } from './postgres-session.ts';
import { warehouse } from './postgres-warehouse.ts';

const raw = (relation: string) =>
  `${schema}.${rawTable(relation.slice(`${marts}.`.length))}`;

type Relations = { readonly lineage: string; readonly status: string };
const tables: Relations = { lineage: derivedLineage, status: derivedStatus };
// Which run took a dataset is no matter of a reader, so marts does not have it.
const views: Relations = {
  lineage: `(SELECT *, NULL AS definition, NULL AS claim FROM ${inMarts('derived_lineage')})`,
  status: inMarts('derived_status'),
};

// One row for each dataset that the lineage or derived_status of the database
// knows. A relation has its schema, such as marts.lengths.
async function lineageRows(
  { lineage, status }: Relations,
  sql: Queries,
): Promise<LineageRow[]> {
  const rows = await sql.unsafe(
    `SELECT coalesce(l.dataset, s.dataset) AS dataset, s.kind, l.relations, l.reads, l.fingerprint, l.definition, l.claim
    FROM ${lineage} l FULL JOIN ${status} s ON s.dataset = l.dataset`,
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

// Each relation that a dataset which the database knows makes, through marts,
// since a login that makes views there can lack a right to the tables, and in a
// question of its own; none before the host applied the warehouse (42P01, and
// 42703 for the one of an older elt), which a refresh refuses.
export async function recordedRelations(
  sql: postgres.TransactionSql,
  signal: AbortSignal | undefined,
): Promise<string[]> {
  try {
    const rows = await sql.savepoint((savepoint) =>
      lineageRows(views, new Stopping(savepoint, signal)),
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

// The derived_lineage of a database.
export class PostgresLineage extends LineageStore {
  readonly #url: string;

  constructor(url: string) {
    super();
    this.#url = url;
    Object.freeze(this);
  }

  override async open(signal: AbortSignal | undefined): Promise<OpenLineage> {
    await using opening = new AsyncDisposableStack();
    const { sql } = new PostgresSession(this.#url, 'elt-derived', {
      idle_timeout: idleLimit,
    });
    // Each call ended by then, so the close waits for nothing: over a silent
    // link a wait would add to what the session of a stopped refresh takes.
    opening.defer(() => sql.end({ timeout: 0 }));
    await warehouse.check(postgresSession(sql), { signal });
    return new OpenPostgresLineage(sql, opening.move());
  }

  override key(name: string): string {
    return identifiers.key(name);
  }
}

// The seconds that the session stays open while a dataset refreshes. The next
// call opens it again, so a network that drops a session which was idle for
// minutes does not fail that call.
const idleLimit = 60;

class OpenPostgresLineage implements OpenLineage {
  readonly #sql: postgres.Sql;
  readonly #opened: AsyncDisposable;

  constructor(sql: postgres.Sql, opened: AsyncDisposable) {
    this.#sql = sql;
    this.#opened = opened;
  }

  async read(signal: AbortSignal | undefined): Promise<LineageRow[]> {
    return await lineageRows(tables, new Stopping(this.#sql, signal));
  }

  async change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await this.#sql.begin(async (transaction) => {
      const sql = new Stopping(transaction, signal);
      await sql.unsafe(
        `LOCK TABLE ${derivedLineage} IN SHARE ROW EXCLUSIVE MODE`,
      );
      await sql.unsafe(
        `INSERT INTO ${derivedLineage} (dataset, relations, reads, fingerprint, definition, claim)
        SELECT dataset, relations, reads, fingerprint, taken->>'definition', taken->>'claim'
        FROM jsonb_to_recordset($1::text::jsonb) AS r(dataset text, relations text[], reads text[], fingerprint text, taken jsonb)
        ORDER BY dataset
        ON CONFLICT (dataset) DO UPDATE SET relations = excluded.relations, reads = excluded.reads, fingerprint = excluded.fingerprint,
          definition = excluded.definition, claim = excluded.claim`,
        [JSON.stringify(next(await lineageRows(tables, sql)))],
      );
    });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#opened[Symbol.asyncDispose]();
  }
}
