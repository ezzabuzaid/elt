import type { MssqlDataSource } from '@zukhruf/sql/mssql';
import {
  SqlServerColumnNotFoundError,
  type SqlServerQueryable,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

import {
  type Claim,
  type LineageRow,
  LineageStore,
  type OpenLineage,
  type RecordedLineage,
  lineageRow,
} from '@eltjs/elt';

import { lockOf, takeLock } from './sql-server-connection.ts';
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
// Which run took a dataset is no matter of a reader, so marts does not have it.
const views: Relations = {
  lineage: `(SELECT *, NULL AS [definition], NULL AS [claim] FROM ${inMarts('derived_lineage')})`,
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
    `SELECT COALESCE(l.[dataset], s.[dataset]) AS [dataset], s.[kind], l.[relations], l.[reads], l.[fingerprint], l.[definition], l.[claim]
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

// Refuses the write that claim is for once another definition took dataset, or
// one below it: Claim.check on the rows that the database has now. Call it first
// in the transaction of the write, since no other run can claim dataset until
// that ends.
export async function holdClaim(
  transaction: SqlServerQueryable,
  claim: Claim,
  dataset: string,
): Promise<void> {
  await check(transaction, claim, dataset, { sql: '', parameters: {} });
}

// holdClaim and takeLock of name, in one call: the definitions are the ones after
// the wait for that lock. The row is locked before it, never the other way round:
// a commit that waits for that lock can hold the row that a claim waits for.
export async function holdClaimAndLock(
  transaction: SqlServerQueryable,
  claim: Claim,
  dataset: string,
  name: string,
): Promise<void> {
  await check(transaction, claim, dataset, lockOf(name));
}

// It locks the row of dataset only: a change writes its rows in no fixed order,
// so a check that locked two could hold one that the change waits for and wait
// for the other (error 1205).
// A claim of a dataset below writes the row of dataset too, so it waits for this
// lock, unless that row is not known: then the run that holds claim records no
// fingerprint. The definitions are read by a statement of their own, since the
// snapshot of one that waited for the lock is from before the wait.
async function check(
  transaction: SqlServerQueryable,
  claim: Claim,
  dataset: string,
  {
    sql,
    parameters,
  }: {
    readonly sql: string;
    readonly parameters: Readonly<Record<string, string>>;
  },
): Promise<void> {
  const rows = await transaction.query(
    `DECLARE @held int;
     SELECT @held = 1 FROM ${derivedLineage} WITH (HOLDLOCK, ROWLOCK) WHERE [dataset] = CAST(@dataset AS nvarchar(300));
     ${sql}
     SELECT r.[value] AS [dataset], l.[definition] FROM OPENJSON(@datasets) AS r
     JOIN ${derivedLineage} AS l ON l.[dataset] = CAST(r.[value] AS nvarchar(300)) COLLATE DATABASE_DEFAULT;`,
    { ...parameters, dataset, datasets: JSON.stringify(claim.datasets) },
  );
  claim.check(
    new Map(
      rows.map(({ dataset: asked, definition }) => [
        String(asked),
        typeof definition === 'string' ? definition : null,
      ]),
    ),
  );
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
         INSERT INTO ${derivedLineage} ([dataset], [relations], [reads], [fingerprint], [definition], [claim])
         SELECT [dataset], [relations], [reads], [fingerprint], [definition], [claim] FROM OPENJSON(@rows)
         WITH ([dataset] nvarchar(300), [relations] nvarchar(max) AS JSON, [reads] nvarchar(max) AS JSON, [fingerprint] char(64),
           [definition] char(64) '$.taken.definition', [claim] char(36) '$.taken.claim');`,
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
