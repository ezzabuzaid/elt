import { SqlServerTableDoesNotExistError } from '@zukhruf/sql/sqlserver';

import {
  type ConnectionCopy,
  DerivedDataset,
  type FailureType,
  type PipelineClock,
  refreshView,
} from '@eltjs/elt';

import { ComputedDataset } from './computed-dataset.ts';
import { SqlServerDerivedStatus } from './sql-server-derived-status.ts';
import {
  SqlServerDestination,
  database,
  sameDatabase,
} from './sql-server-destination.ts';
import { identifiers } from './sql-server-identifiers.ts';
import { marts, warehouse } from './sql-server-schemas.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import {
  type SqlServerView,
  publishViews,
  withdrawView,
} from './sql-server-views.ts';
import { warehouse as declaration } from './sql-server-warehouse.ts';

// A view over what the pipeline loads into one SQL Server database: derived
// data that SQL Server computes on each read, as a dbt model materialized as
// a view is. It lives in marts, where its SQL's bare names resolve first, and
// then in dbo, so it reads reader views. Its inputs are the relations its
// SQL reads, so it names none of them. It appears, or waits, as refreshView
// of elt says.
export class View extends DerivedDataset<SqlServerTable> {
  readonly name: string;
  // The database the view lives in, where a computed dataset after it reads
  // it.
  readonly into: SqlServerDestination;
  readonly #view: SqlServerView;

  constructor({
    into,
    name,
    description,
    columns,
    sql,
  }: {
    into: SqlServerDestination;
    name: string;
    description: string;
    columns: Readonly<Record<string, string>>;
    sql: string;
  }) {
    super();
    this.name = name;
    this.into = into;
    this.#view = { name, description, columns, query: sql };
    Object.freeze(this);
  }

  get qualifiedName(): string {
    return `${marts}.${this.name}`;
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
  }): void {
    if (made(copies, this.into).has(identifiers.key(this.qualifiedName)))
      throw new TypeError(
        `View ${this.qualifiedName} has the name of a table or reader view a copy makes`,
      );
  }

  override failureType(error: unknown): FailureType {
    return this.into.failureType(error);
  }

  override async refresh({
    copies,
    earlier,
    clock,
    signal,
  }: {
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
    readonly earlier: readonly DerivedDataset<SqlServerTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void> {
    await using dataSource = this.into[database].dataSource();
    await declaration.check(dataSource);
    await refreshView({
      publish: () =>
        dataSource.transaction((transaction) =>
          publishViews(transaction, [this.#view]),
        ),
      missing: missingRelation,
      awaited: new Set([
        ...made(copies, this.into),
        ...earlier
          .flatMap(derivedRelations)
          .map((relation) => identifiers.key(relation)),
      ]),
      withdraw: () => withdrawView(dataSource, this.name),
      status: new SqlServerDerivedStatus(
        dataSource,
        this.qualifiedName,
        'view',
        clock,
      ),
      signal,
    });
  }
}

// The schema-qualified relation that SQL Server found missing, as CREATE
// VIEW over a relation that no schema has fails (a relation that goes away
// after the view was made fails each read of the view with 4413 instead, ADR
// 0006), in lower case, as the database compares names, with a bare name
// resolved in marts, where
// the view's SQL reads bare names from first. The message names the relation
// without brackets, as [_warehouse].[raw_x] gives '_warehouse.raw_x' (probe
// of 2026-11-20).
function missingRelation(error: unknown): string | undefined {
  if (!(error instanceof SqlServerTableDoesNotExistError)) return undefined;
  const name = /^Invalid object name '(.+)'\.$/.exec(error.message)?.[1];
  if (name === undefined) return undefined;
  return identifiers.key(name.includes('.') ? name : `${marts}.${name}`);
}

// The reader views in marts and the raw tables in _warehouse that the
// pipeline's copies make in the database of into, schema-qualified and in
// lower case.
export function made(
  copies: readonly ConnectionCopy<SqlServerTable>[],
  into: SqlServerDestination,
): Set<string> {
  return new Set(
    copies.flatMap(({ connection: { destination }, copy: { to } }) =>
      sameDatabase(destination, into)
        ? [`${marts}.${to.name}`, `${warehouse}.${to.raw}`].map((relation) =>
            identifiers.key(relation),
          )
        : [],
    ),
  );
}

// The relations that a derived dataset makes, schema-qualified: each one of a
// computed dataset, else the one that a kind names.
function derivedRelations(
  dataset: DerivedDataset<SqlServerTable>,
): readonly string[] {
  if (dataset instanceof ComputedDataset) return dataset.relations;
  return 'qualifiedName' in dataset && typeof dataset.qualifiedName === 'string'
    ? [dataset.qualifiedName]
    : [];
}
