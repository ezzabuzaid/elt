import { UnavailableError, open, sqliteResultCode } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import {
  type Claim,
  type ConnectionCopy,
  DerivedDataset,
  type FailureType,
  type PipelineClock,
  type Reads,
  type RefreshTrigger,
  knownReads,
  refreshView,
  syncHistoryRelations,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { SQLiteDerivedStatus } from './sqlite-derived-status.ts';
import { type SQLiteDestination, sameFile } from './sqlite-destination.ts';
import { identifiers } from './sqlite-identifiers.ts';
import { holdClaim, recordedRelations } from './sqlite-lineage.ts';
import { declaredColumns, directReads, standIn } from './sqlite-reads.ts';
import { recordSkipped } from './sqlite-skipped.ts';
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
  // Each column with its description, as declared.
  readonly columns: Readonly<Record<string, string>>;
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
    this.columns = Object.freeze({ ...columns });
    this.#view = { name, description, columns: this.columns, query: sql };
    declaredColumns.set(this, new Map([[name, Object.keys(this.columns)]]));
    Object.freeze(this);
  }

  get relations(): readonly string[] {
    return [this.name];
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

  // SQLite tells which relations the SQL names, with a stand-in for each one
  // that a dataset of among makes in this file. A relation whose columns its
  // dataset declares need not be there; each other one has them in the file.
  // The names need one more question, with a stand-in for each dataset that the
  // file recorded too, so they do not depend on what the pipeline declares.
  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SQLiteTable>[];
  }): Promise<Reads<SQLiteTable>> {
    const here = among.filter(({ into }) => sameFile(into, this.into));
    const makers = new Map(
      here.flatMap((dataset) =>
        dataset.relations.map((name) => [name.toLowerCase(), dataset] as const),
      ),
    );
    try {
      using database = open(this.into.path, {
        readOnly: true,
        timeout: busyTimeout,
      });
      const stored = database.prepare(
        `SELECT "name" FROM pragma_table_xinfo(?, 'main')`,
      );
      for (const dataset of here)
        for (const name of dataset.relations)
          standIn(
            database,
            name,
            () =>
              declaredColumns.get(dataset)?.get(name) ??
              stored.all(name).map((row) => String(row.name)),
          );
      const recorded = recordedRelations(database).filter(
        (name) => !makers.has(name.toLowerCase()),
      );
      const ends = new Set([
        ...makers.keys(),
        ...Object.keys(syncHistoryRelations),
      ]);
      const readUpToEnds = () =>
        directReads(database, {
          query: this.#view.query,
          made: (name) => ends.has(name.toLowerCase()),
        });
      const relations = readUpToEnds();
      for (const name of recorded) {
        standIn(database, name, () =>
          stored.all(name).map((row) => String(row.name)),
        );
        ends.add(name.toLowerCase());
      }
      return {
        ...knownReads({
          into: this.into,
          inputs: [{ into: this.into, relations }],
          among: here,
          sameStore: sameFile,
          key: (name) => identifiers.key(name),
        }),
        names: readUpToEnds(),
      };
    } catch (error) {
      const relation = missingRelation(error);
      if (relation !== undefined)
        return { kind: 'missing', maker: makers.get(relation) };
      // SQLite cannot open the file, or refuses the SQL as things stand; the
      // refresh meets the same error and fails with it. Node itself refuses
      // SQL that holds no statement.
      if (
        error instanceof UnavailableError ||
        sqliteResultCode(error) !== undefined ||
        (Error.isError(error) &&
          'code' in error &&
          error.code === 'ERR_INVALID_ARG_VALUE')
      )
        return { kind: 'unknown' };
      throw error;
    }
  }

  override async skip({
    by,
    claim,
    clock,
  }: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
  }): Promise<void> {
    await recordSkipped(this.into, {
      dataset: this.name,
      kind: 'view',
      by,
      claim,
      clock,
    });
  }

  override async definition(): Promise<string> {
    return this.#view.query;
  }

  override failureType(error: unknown): FailureType {
    return this.into.failureType(error);
  }

  override async refresh({
    copies,
    earlier,
    clock,
    signal,
    trigger,
  }: {
    readonly copies: readonly ConnectionCopy<SQLiteTable>[];
    readonly earlier: readonly DerivedDataset<SQLiteTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // A view holds no rows, so it has none to remove after a clear.
    if (trigger.kind === 'clear') return;
    using database = open(this.into.path, { timeout: busyTimeout });
    const { claim } = trigger;
    const change = (work: () => void) =>
      transaction(
        database,
        () => {
          holdClaim(database, claim);
          work();
        },
        { mode: 'immediate' },
      );
    await refreshView({
      publish: async () => {
        database.prepare(this.#view.query);
        change(() => publishSQLiteViews(database, { views: [this.#view] }));
      },
      missing: missingRelation,
      awaited: new Set([
        ...this.#made(copies),
        ...earlier
          .flatMap(({ relations }) => relations)
          .map((name) => name.toLowerCase()),
      ]),
      withdraw: async () =>
        change(() => withdrawSQLiteView(database, this.name)),
      status: new SQLiteDerivedStatus(
        database,
        this.name,
        'view',
        clock,
        claim,
      ),
      signal,
    });
  }

  // The reader views and raw tables the pipeline's copies make in this view's
  // file, in lower case, as SQLite compares names.
  #made(copies: readonly ConnectionCopy<SQLiteTable>[]): Set<string> {
    return new Set(
      copies
        .filter(({ connection }) => sameFile(connection.destination, this.into))
        .flatMap(({ copy: { to } }) => [to.name, to.raw])
        .map((name) => name.toLowerCase()),
    );
  }
}

// The relation that SQLite found missing, in lower case, as it compares names.
function missingRelation(error: unknown): string | undefined {
  return Error.isError(error)
    ? /^no such table: (?:main\.)?(.+)$/.exec(error.message)?.[1]?.toLowerCase()
    : undefined;
}
