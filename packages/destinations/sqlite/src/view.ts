import { open } from '@zukhruf/sqlite-open';

import {
  type ConnectionCopy,
  DerivedDataset,
  type FailureType,
  type PipelineClock,
  refreshView,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { ComputedDataset } from './computed-dataset.ts';
import { SQLiteDerivedStatus } from './sqlite-derived-status.ts';
import { SQLiteDestination } from './sqlite-destination.ts';
import type { SQLiteTable } from './sqlite-table.ts';
import {
  type SQLiteView,
  publishSQLiteViews,
  withdrawSQLiteView,
} from './sqlite-views.ts';

// A view over what the pipeline loads into one SQLite file: derived data
// that SQLite computes on each read, as a dbt model materialized as a view
// is. Its inputs are the relations its SQL reads, so it names none of them.
// It appears, or waits, as refreshView of elt says.
export class View extends DerivedDataset<SQLiteTable> {
  readonly name: string;
  // The SQLite file the view lives in, where a computed dataset after it
  // reads it.
  readonly into: SQLiteDestination;
  readonly #view: SQLiteView;

  constructor({
    into,
    name,
    description,
    columns,
    sql,
  }: {
    into: SQLiteDestination;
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

  override validate({
    copies,
  }: {
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
  }): void {
    if (this.#made(copies).has(this.name.toLowerCase()))
      throw new TypeError(
        `View ${this.name} has the name of a relation a copy makes`,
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
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
    readonly earlier: readonly DerivedDataset<SQLiteTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void> {
    using database = open(this.into.path, { timeout: busyTimeout });
    await refreshView({
      publish: async () => {
        database.prepare(this.#view.query);
        publishSQLiteViews(database, { views: [this.#view] });
      },
      missing: (error) =>
        Error.isError(error)
          ? /^no such table: (?:main\.)?(.+)$/
              .exec(error.message)?.[1]
              ?.toLowerCase()
          : undefined,
      awaited: new Set([
        ...this.#made(copies),
        ...earlier.flatMap(derivedRelations).map((name) => name.toLowerCase()),
      ]),
      withdraw: async () => withdrawSQLiteView(database, this.name),
      status: new SQLiteDerivedStatus(database, this.name, 'view', clock),
      signal,
    });
  }

  // The reader views and raw tables the pipeline's copies make in this view's
  // file, in lower case, as SQLite compares names.
  #made(copies: readonly ConnectionCopy<SQLiteTable>[]): Set<string> {
    return new Set(
      copies
        .filter(
          ({ connection: { destination } }) =>
            destination instanceof SQLiteDestination &&
            destination.path === this.into.path,
        )
        .flatMap(({ copy: { to } }) => [to.name, to.raw])
        .map((name) => name.toLowerCase()),
    );
  }
}

// The relations that a derived dataset makes: each one of a computed dataset,
// else the one that it is named after.
function derivedRelations(
  dataset: DerivedDataset<SQLiteTable>,
): readonly string[] {
  return dataset instanceof ComputedDataset
    ? dataset.relations
    : [dataset.name];
}
