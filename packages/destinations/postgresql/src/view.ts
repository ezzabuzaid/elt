import postgres from 'postgres';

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

import { postgresSession } from './postgres-checkpoint-session.ts';
import { holdClaim } from './postgres-claim.ts';
import { PostgresDerivedStatus } from './postgres-derived-status.ts';
import {
  type PostgresDestination,
  sameDatabase,
} from './postgres-destination.ts';
import { failureType } from './postgres-failure-type.ts';
import { identifiers } from './postgres-identifiers.ts';
import { recordedRelations } from './postgres-lineage.ts';
import { marts, warehouse } from './postgres-schemas.ts';
import { OwnedSession, PostgresSession, Stopping } from './postgres-session.ts';
import { recordSkipped } from './postgres-skipped.ts';
import { syncHistoryViews } from './postgres-sync-history-schema.ts';
import type { PostgresTable } from './postgres-table.ts';
import {
  type PostgresView,
  checkView,
  publishPostgresViews,
  readRelations,
  withdrawPostgresView,
} from './postgres-views.ts';
import { warehouse as declaration } from './postgres-warehouse.ts';

// The URLs of the databases that the last question of a view could not reach.
// A host that never answers holds each connection for connect_timeout, 30 s
// unless the URL sets it, so no view asks there again until a refresh of a
// view reached the database.
const unreached = new Set<string>();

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
  // Each column with its description, as declared.
  readonly columns: Readonly<Record<string, string>>;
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
    this.columns = Object.freeze({ ...columns });
    this.#view = { name, description, columns: this.columns, query: sql };
    checkView(this.#view);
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
    readonly copies: readonly ConnectionCopy<PostgresTable>[];
  }): void {
    if (made(copies, this.into).has(this.qualifiedName))
      throw new TypeError(
        `View ${this.qualifiedName} has the name of a table or reader view a copy makes`,
      );
  }

  // Postgres tells from its catalog which relations the SQL reads, while each
  // one that it names is there; else which one is missing. A question that
  // fails in any other way is unknown: the refresh meets the same error, and
  // it fails this view alone and names it.
  override async reads({
    among,
    signal,
  }: {
    readonly among: readonly DerivedDataset<PostgresTable>[];
    readonly signal?: AbortSignal;
  }): Promise<Reads<PostgresTable>> {
    if (unreached.has(this.into.url)) return { kind: 'unknown' };
    const here = among.filter(({ into }) => sameDatabase(into, this.into));
    let read: Awaited<ReturnType<typeof readRelations>>;
    try {
      await using session = new PostgresSession(this.into.url, 'elt-derived');
      // The signal ends the wait for the connection too.
      read = await session.sql
        .begin(async (transaction) =>
          readRelations(
            transaction,
            {
              query: this.#view.query,
              made: [
                ...here.flatMap(({ relations }) => relations),
                ...syncHistoryViews.map(({ name }) => `${marts}.${name}`),
              ],
              recorded: await recordedRelations(transaction, signal),
            },
            signal,
          ),
        )
        .signal(signal);
    } catch (error) {
      signal?.throwIfAborted();
      const relation = missingRelation(error);
      if (relation !== undefined)
        return {
          kind: 'missing',
          maker: here.find(({ relations }) => relations.includes(relation)),
        };
      if (failureType(error) === 'transient') unreached.add(this.into.url);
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
    signal,
  }: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void> {
    await recordSkipped(this.into, {
      dataset: this.qualifiedName,
      kind: 'view',
      by,
      claim,
      clock,
      signal,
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
    readonly copies: readonly ConnectionCopy<PostgresTable>[];
    readonly earlier: readonly DerivedDataset<PostgresTable>[];
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    // A view holds no rows, so it has none to remove after a clear.
    if (trigger.kind === 'clear') return;
    // Each statement of the refresh stops with its signal, as a pass's stops
    // with the pass's (elt ADR 0050). The ROLLBACK that postgres.js sends
    // after a stop, and the end of the session, run without it, so the
    // session holds no transaction.
    await using session = new OwnedSession(this.into.url, 'elt-derived', {
      signal,
      clock,
    });
    // marts and derived_status are the warehouse declaration's, which the
    // host applied.
    await declaration.check(postgresSession(session.sql), { signal });
    unreached.delete(this.into.url);
    const { claim } = trigger;
    const change = async (
      work: (transaction: postgres.TransactionSql) => Promise<void>,
    ) => {
      await session.sql.begin(async (transaction) => {
        await holdClaim(new Stopping(transaction, signal), claim);
        await work(transaction);
      });
    };
    await refreshView({
      publish: () =>
        change((transaction) =>
          publishPostgresViews(transaction, [this.#view], signal),
        ),
      missing: missingRelation,
      awaited: new Set([
        ...made(copies, this.into),
        ...earlier.flatMap(({ relations }) => relations),
      ]),
      withdraw: () =>
        change((transaction) =>
          withdrawPostgresView(transaction, this.name, signal),
        ),
      // Its writes stop too, so a stopped refresh records no status (ADR
      // 0025).
      status: new PostgresDerivedStatus(
        new Stopping(session.sql, signal),
        this.qualifiedName,
        'view',
        clock,
        claim,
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
      sameDatabase(destination, into)
        ? [`${marts}.${to.name}`, `${warehouse}.${to.raw}`]
        : [],
    ),
  );
}
