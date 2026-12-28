import type { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  SqlServerColumnNotFoundError,
  type SqlServerQueryable,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

import {
  type LineageRow,
  LineageStore,
  type OpenLineage,
  type RecordedLineage,
  lineageRow,
} from '@eltjs/elt';

import { takeLock } from './sql-server-connection.ts';
import { identifiers, rawTable } from './sql-server-identifiers.ts';
import { inMarts, marts, warehouse as schema } from './sql-server-schemas.ts';
import {
  derivedLineage,
  derivedStatus,
  warehouse,
} from './sql-server-warehouse.ts';

const raw = (relation: string) =>
  `${schema}.${rawTable(relation.slice(`${marts}.`.length))}`;

type Relations = { readonly lineage: string; readonly status: string };
const tables: Relations = { lineage: derivedLineage, status: derivedStatus };
const views: Relations = {
  lineage: inMarts('derived_lineage'),
  status: inMarts('derived_status'),
};

// One row for each dataset that the lineage or derived_status of the database
// knows. A relation has its schema, such as marts.lengths.
async function lineageRows(
  { lineage, status }: Relations,
  queryable: SqlServerQueryable,
  signal: AbortSignal | undefined,
): Promise<LineageRow[]> {
  const key = (name: string) => identifiers.key(name);
  const rows = await queryable.query(
    `SELECT COALESCE(l.[dataset], s.[dataset]) AS [dataset], s.[kind], l.[relations], l.[reads], l.[fingerprint]
     FROM ${lineage} AS l FULL JOIN ${status} AS s ON s.[dataset] = l.[dataset]`,
    {},
    { signal },
  );
  const former = rows.some(({ relations }) => relations === null)
    ? await queryable.query(
        `SELECT CONCAT(SCHEMA_NAME([schema_id]), N'.', [name]) AS [name] FROM sys.objects WHERE SCHEMA_NAME([schema_id]) IN (N'${marts}', N'${schema}')`,
        {},
        { signal },
      )
    : [];
  const stored = new Set(former.map(({ name }) => key(String(name))));
  return rows.map((row) => lineageRow(row, { raw, key, stored }));
}

// Each relation that a dataset which the database knows makes, through marts,
// since a login that makes views there can lack a right to the tables; none
// before a history published the views of this elt.
export async function recordedRelations(
  queryable: SqlServerQueryable,
  signal: AbortSignal | undefined,
): Promise<string[]> {
  try {
    const rows = await lineageRows(views, queryable, signal);
    return rows.flatMap(({ dataset, relations }) => relations ?? [dataset]);
  } catch (error) {
    if (
      error instanceof SqlServerTableDoesNotExistError ||
      error instanceof SqlServerColumnNotFoundError
    )
      return [];
    throw error;
  }
}

// The derived_lineage of a database.
export class SqlServerLineage extends LineageStore {
  readonly #connect: () => MssqlDataSource;

  constructor(connect: () => MssqlDataSource) {
    super();
    this.#connect = connect;
    Object.freeze(this);
  }

  override async open(): Promise<OpenLineage> {
    await using opening = new AsyncDisposableStack();
    const dataSource = opening.use(this.#connect());
    await warehouse.check(dataSource);
    return new OpenSqlServerLineage(dataSource, opening.move());
  }

  override key(name: string): string {
    return identifiers.key(name);
  }
}

// On one data source, whose pool logs in again when its connection ended while
// a dataset refreshed.
class OpenSqlServerLineage implements OpenLineage {
  readonly #dataSource: MssqlDataSource;
  readonly #opened: AsyncDisposable;

  constructor(dataSource: MssqlDataSource, opened: AsyncDisposable) {
    this.#dataSource = dataSource;
    this.#opened = opened;
  }

  async read(signal: AbortSignal | undefined): Promise<LineageRow[]> {
    return await lineageRows(tables, this.#dataSource, signal);
  }

  async change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await this.#dataSource.transaction(async (transaction) => {
      await takeLock(transaction, derivedLineage);
      await transaction.query(
        `DELETE l FROM ${derivedLineage} AS l JOIN OPENJSON(@rows) WITH ([dataset] nvarchar(300)) AS r ON r.[dataset] = l.[dataset];
         INSERT INTO ${derivedLineage} ([dataset], [relations], [reads], [fingerprint])
         SELECT [dataset], [relations], [reads], [fingerprint] FROM OPENJSON(@rows)
         WITH ([dataset] nvarchar(300), [relations] nvarchar(max) AS JSON, [reads] nvarchar(max) AS JSON, [fingerprint] char(64));`,
        {
          rows: JSON.stringify(
            next(await lineageRows(tables, transaction, signal)),
          ),
        },
        { signal },
      );
    });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#opened[Symbol.asyncDispose]();
  }
}
