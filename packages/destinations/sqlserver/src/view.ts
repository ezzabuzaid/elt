import {
  type SqlServerQueryable,
  SqlServerTableDoesNotExistError,
} from '@zukhruf/sql/sqlserver';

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
} from '@eltjs/elt';

import { SqlServerDerivedStatus } from './sql-server-derived-status.ts';
import {
  SqlServerDestination,
  connectDestination,
  sameDatabase,
} from './sql-server-destination.ts';
import { failureType } from './sql-server-failure-type.ts';
import { identifiers } from './sql-server-identifiers.ts';
import { holdClaimAndLock, recordedRelations } from './sql-server-lineage.ts';
import { marts, warehouse } from './sql-server-schemas.ts';
import { recordSkipped } from './sql-server-skipped.ts';
import { syncHistoryViews } from './sql-server-sync-history-schema.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import {
  type SqlServerView,
  publishViews,
  readRelations,
  withdrawView,
} from './sql-server-views.ts';
import { warehouse as declaration } from './sql-server-warehouse.ts';

// The databases that the last question of a view could not reach. A host that
// never answers holds each connection for 15 s, so no view asks there again
// until a refresh of a view reached the database.
const unreached = new Set<SqlServerDestination>();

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
  // Each column with its description, as declared.
  readonly columns: Readonly<Record<string, string>>;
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
    this.columns = Object.freeze({ ...columns });
    this.#view = { name, description, columns: this.columns, query: sql };
    Object.freeze(this);
  }

  get qualifiedName(): string {
    return `${marts}.${this.name}`;
  }

  get relations(): readonly string[] {
    return [this.qualifiedName];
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

  // SQL Server tells from its catalog which relations the SQL reads, while
  // each one that it names is there; else which one is missing. A question
  // that fails in any other way is unknown: the refresh meets the same error,
  // and it fails this view alone and names it.
  override async reads({
    among,
    signal,
  }: {
    readonly among: readonly DerivedDataset<SqlServerTable>[];
    readonly signal?: AbortSignal;
  }): Promise<Reads<SqlServerTable>> {
    if ([...unreached].some((into) => sameDatabase(into, this.into)))
      return { kind: 'unknown' };
    const here = among.filter(({ into }) => sameDatabase(into, this.into));
    let read: Awaited<ReturnType<typeof readRelations>>;
    try {
      await using dataSource = connectDestination(this.into);
      const recorded = await recordedRelations(dataSource, signal);
      read = await readRelations(
        dataSource,
        {
          query: this.#view.query,
          made: [
            ...here.flatMap(({ relations }) => relations),
            ...syncHistoryViews.map(({ name }) => `${marts}.${name}`),
          ],
          recorded,
        },
        signal,
      );
    } catch (error) {
      signal?.throwIfAborted();
      const relation = missingRelation(error);
      if (relation !== undefined)
        return {
          kind: 'missing',
          maker: here.find(({ relations }) =>
            relations.some((name) => identifiers.key(name) === relation),
          ),
        };
      if (failureType(error) === 'transient') unreached.add(this.into);
      return { kind: 'unknown' };
    }
    if (read === undefined) return { kind: 'unknown' };
    return {
      ...knownReads({
        into: this.into,
        inputs: [{ into: this.into, relations: read.relations }],
        among,
        sameStore: sameDatabase,
        key: (name) => identifiers.key(name),
      }),
      names: read.names,
    };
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
      dataset: this.qualifiedName,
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
    readonly copies: readonly ConnectionCopy<SqlServerTable>[];
    readonly earlier: readonly DerivedDataset<SqlServerTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // A view holds no rows, so it has none to remove after a clear.
    if (trigger.kind === 'clear') return;
    await using dataSource = connectDestination(this.into);
    await declaration.check(dataSource);
    for (const into of unreached)
      if (sameDatabase(into, this.into)) unreached.delete(into);
    const { claim } = trigger;
    const change = (work: (transaction: SqlServerQueryable) => Promise<void>) =>
      dataSource.transaction(async (transaction) => {
        await holdClaimAndLock(transaction, claim, this.qualifiedName, marts);
        await work(transaction);
      });
    await refreshView({
      publish: () =>
        change((transaction) => publishViews(transaction, [this.#view])),
      missing: missingRelation,
      awaited: new Set([
        ...made(copies, this.into),
        ...earlier
          .flatMap(({ relations }) => relations)
          .map((relation) => identifiers.key(relation)),
      ]),
      withdraw: () =>
        change((transaction) => withdrawView(transaction, this.name)),
      status: new SqlServerDerivedStatus(
        dataSource,
        this.qualifiedName,
        'view',
        clock,
        claim,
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
