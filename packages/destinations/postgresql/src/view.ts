import postgres from 'postgres';

import {
  type ConnectionCopy,
  DerivedDataset,
  type FailureType,
  type PipelineClock,
  refreshView,
} from '@eltjs/elt';

import { ComputedDataset } from './computed-dataset.ts';
import { postgresSession } from './postgres-checkpoint-session.ts';
import { PostgresDerivedStatus } from './postgres-derived-status.ts';
import { PostgresDestination } from './postgres-destination.ts';
import { marts, warehouse } from './postgres-schemas.ts';
import { PostgresSession, Stopping } from './postgres-session.ts';
import type { PostgresTable } from './postgres-table.ts';
import {
  type PostgresView,
  checkView,
  publishPostgresViews,
  withdrawPostgresView,
} from './postgres-views.ts';
import { warehouse as declaration } from './postgres-warehouse.ts';

// A view over what the pipeline loads into one Postgres database: derived
// data that Postgres computes on each read, as a dbt model materialized as a
// view is. It lives in marts, where its SQL's bare names resolve too, so it
// reads reader views only. Its inputs are the relations its SQL reads, so it names none of them.
// It appears, or waits, as refreshView of elt says.
export class View extends DerivedDataset<PostgresTable> {
  readonly name: string;
  // The database the view lives in, where a computed dataset after it reads
  // it.
  readonly into: PostgresDestination;
  readonly #view: PostgresView;

  constructor({
    into,
    name,
    description,
    columns,
    sql,
  }: {
    into: PostgresDestination;
    name: string;
    description: string;
    columns: Readonly<Record<string, string>>;
    sql: string;
  }) {
    super();
    this.name = name;
    this.into = into;
    this.#view = { name, description, columns, query: sql };
    checkView(this.#view);
    Object.freeze(this);
  }

  get qualifiedName(): string {
    return `${marts}.${this.name}`;
  }

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<PostgresTable>[];
  }): void {
    if (made(copies, this.into).has(this.qualifiedName))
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
    readonly copies: readonly ConnectionCopy<PostgresTable>[];
    readonly earlier: readonly DerivedDataset<PostgresTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void> {
    // Each statement of the refresh stops with its signal, as a pass's stops
    // with the pass's (elt ADR 0050). The ROLLBACK that postgres.js sends
    // after a stop, and the end of the session, run without it, so the
    // session holds no transaction.
    await using session = new PostgresSession(this.into.url, 'elt-derived');
    // marts and derived_status are the warehouse declaration's, which the
    // host applied.
    await declaration.check(postgresSession(session.sql), { signal });
    await refreshView({
      publish: async () => {
        await session.sql.begin((transaction) =>
          publishPostgresViews(transaction, [this.#view], signal),
        );
      },
      missing: missingRelation,
      awaited: new Set([
        ...made(copies, this.into),
        ...earlier.flatMap(derivedRelations),
      ]),
      withdraw: async () => {
        await session.sql.begin((transaction) =>
          withdrawPostgresView(transaction, this.name, signal),
        );
      },
      // Its writes stop too, so a stopped refresh records no status (ADR
      // 0025).
      status: new PostgresDerivedStatus(
        new Stopping(session.sql, signal),
        this.qualifiedName,
        'view',
        clock,
      ),
      signal,
    });
  }
}

// The schema-qualified relation that Postgres found missing, with a bare name
// resolved in marts, where the view's SQL reads bare names from.
function missingRelation(error: unknown): string | undefined {
  if (!(error instanceof postgres.PostgresError) || error.code !== '42P01')
    return undefined;
  const name = /^relation "(.+)" does not exist$/.exec(error.message)?.[1];
  if (name === undefined) return undefined;
  return name.includes('.') ? name : `${marts}.${name}`;
}

// The reader views in marts and the raw tables in _warehouse that the
// pipeline's copies make in the database of into, schema-qualified.
export function made(
  copies: readonly ConnectionCopy<PostgresTable>[],
  into: PostgresDestination,
): Set<string> {
  return new Set(
    copies.flatMap(({ connection: { destination }, copy: { to } }) =>
      destination instanceof PostgresDestination && destination.url === into.url
        ? [`${marts}.${to.name}`, `${warehouse}.${to.raw}`]
        : [],
    ),
  );
}

// The relations that a derived dataset makes, schema-qualified: each one of a
// computed dataset, else the one that a kind names.
function derivedRelations(
  dataset: DerivedDataset<PostgresTable>,
): readonly string[] {
  if (dataset instanceof ComputedDataset) return dataset.relations;
  return 'qualifiedName' in dataset && typeof dataset.qualifiedName === 'string'
    ? [dataset.qualifiedName]
    : [];
}
