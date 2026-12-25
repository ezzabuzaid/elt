import { quoteIdentifier } from '@zukhruf/sql/postgres';

import type { TargetComments } from './postgres-comments.ts';
import type { Transaction } from './postgres-load.ts';
import { inMarts, marts } from './postgres-schemas.ts';
import { type Queries, fixedText } from './postgres-session.ts';

// The position a reader reads at: the one a reading set for its
// transaction, or, for a session that set none, past every commit, so the
// view shows the target as it is now and no row of its history.
const position = `coalesce(nullif(current_setting('elt.position', true), '')::integer, 2147483647)`;

// The view in marts that readers see a target through: exactly the stream's
// columns and loaded_at, none of the internal ones, created with the target
// and described by the comments of those columns. It reads the target as of the
// position its reader set: the rows that the target had then, and that it
// still has or its history kept.
export class TargetReaderView {
  readonly #name: string;
  // The target's and its history's qualified names, and the columns the
  // view lists, with their comments.
  readonly #target: string;
  readonly #history: string;
  readonly #columns: readonly string[];
  readonly #comments: TargetComments;

  constructor(
    name: string,
    target: string,
    history: string,
    columns: readonly string[],
    comments: TargetComments,
  ) {
    this.#name = name;
    this.#target = target;
    this.#history = history;
    this.#columns = columns;
    this.#comments = comments;
    Object.freeze(this);
  }

  get qualifiedName(): string {
    return inMarts(this.#name);
  }

  // What prepare reads of the view, with its other reads.
  existing(sql: Queries) {
    return sql.unsafe<ExistingView[]>(
      `SELECT c.relkind,
         ARRAY(SELECT attname::text FROM pg_attribute
           WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped ORDER BY attnum) AS columns,
         ARRAY(SELECT DISTINCT d.refobjid FROM pg_rewrite r JOIN pg_depend d
           ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid AND d.refclassid = 'pg_class'::regclass
           WHERE r.ev_class = c.oid AND d.refobjid <> c.oid ORDER BY d.refobjid)
           = ARRAY(SELECT own::oid FROM unnest(ARRAY[to_regclass($2), to_regclass($3)]) AS own ORDER BY own::oid) AS "own"
       FROM pg_class c WHERE c.oid = to_regclass($1)`,
      [this.qualifiedName, this.#target, this.#history],
      fixedText,
    );
  }

  // Refuses, before anything is read, a relation that no load made: not a
  // view, a view that reads other relations than described's does, which are
  // the target and its history, or one that shows a column that the target,
  // whose columns are stored, does not store. Postgres rewrites the text of a
  // view, so what the view reads tells whose it is: a host's view over the
  // target alone is refused, as taking its columns for the stream's would
  // empty the others. Any other view is the reader view, of the stream's
  // columns or of those it had before, which evolving the target replaces.
  refuse(
    [existing]: readonly ExistingView[],
    stored: readonly { readonly name: string }[],
  ): void {
    if (existing === undefined) return;
    if (
      existing.relkind !== 'v' ||
      !existing.own ||
      !existing.columns.every((shown) =>
        stored.some(({ name }) => name === shown),
      )
    )
      throw new TypeError(
        `${this.qualifiedName} is not a view of exactly ${this.#target}; drop it or reset the warehouse`,
      );
  }

  // What describe reads: whether the view exists, and its comments. The reads
  // go out when this is called, so a caller sends them with its other
  // statements.
  reading(sql: Queries): Promise<ViewReading> {
    return Promise.all([
      sql.unsafe<{ exists: boolean }[]>(
        'SELECT to_regclass($1) IS NOT NULL AS "exists"',
        [this.qualifiedName],
        fixedText,
      ),
      this.commenting(sql),
    ]).then(([[view], comments]) => ({
      exists: view?.exists === true,
      comments,
    }));
  }

  // The view's comments, as formatted gives them.
  commenting(sql: Queries): Promise<string> {
    return this.#comments.formatted(sql, 'VIEW', marts, this.#name);
  }

  // The text that describes the view as reading found it. The view is
  // created only when absent and never replaced by a commit: replacing a
  // view readers can see would lock them out. prepare refused any view not
  // this load's own.
  described({ exists, comments }: ViewReading): string {
    if (exists) return comments;
    const columns = this.#columns.map(quoteIdentifier).join(', ');
    return `CREATE VIEW ${this.qualifiedName} AS SELECT ${columns} FROM ${this.#target} WHERE "committed_in" <= ${position} UNION ALL SELECT ${columns} FROM ${this.#history} AS "_elt_old" WHERE "_elt_old"."committed_in" <= ${position} AND "_elt_old"."replaced_in" > ${position};${comments}`;
  }

  async describe(sql: Transaction): Promise<void> {
    await sql.unsafe(this.described(await this.reading(sql)));
  }

  async drop(sql: Transaction): Promise<void> {
    await sql.unsafe(`DROP VIEW IF EXISTS ${this.qualifiedName}`);
  }
}

type ExistingView = {
  readonly relkind: string;
  readonly columns: string[];
  // Whether it reads exactly the target and its history.
  readonly own: boolean;
};

export type ViewReading = {
  readonly exists: boolean;
  readonly comments: string;
};
