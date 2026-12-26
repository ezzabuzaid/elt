import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { TargetDescriptions } from './sql-server-descriptions.ts';
import { quote } from './sql-server-identifiers.ts';
import { inMarts, marts } from './sql-server-schemas.ts';

// The position past every commit, which reads each target as it is now and
// no row of its history.
export const now = '9223372036854775807';

// The position a reader reads at: the one a reading set in its session
// context, or now for a session that set none (ADR 0010).
export const position = `ISNULL(TRY_CAST(SESSION_CONTEXT(N'elt.position') AS bigint), ${now})`;

// The view in marts that readers see a target through: exactly the stream's
// columns and loaded_at, none of the internal ones, made with the target and
// described by the descriptions of those columns. It reads the target as of
// the position its reader set: the rows that the target had then, and that
// it still has or its history kept.
export class TargetReaderView {
  readonly #name: string;
  readonly #target: string;
  readonly #history: string;
  readonly #columns: readonly string[];
  readonly #descriptions: TargetDescriptions;

  constructor(
    name: string,
    target: string,
    history: string,
    columns: readonly string[],
    descriptions: TargetDescriptions,
  ) {
    this.#name = name;
    this.#target = target;
    this.#history = history;
    this.#columns = columns;
    this.#descriptions = descriptions;
    Object.freeze(this);
  }

  get qualifiedName(): string {
    return inMarts(this.#name);
  }

  // The columns that the stored view shows, in order, or null when no view is
  // stored.
  async shown(
    connection: SqlServerQueryable,
  ): Promise<readonly string[] | null> {
    const columns = await connection.query(
      `SELECT c.[name] FROM sys.columns AS c WHERE c.[object_id] = OBJECT_ID(@view, N'V') ORDER BY c.[column_id]`,
      { view: this.qualifiedName },
    );
    return columns.length === 0
      ? null
      : columns.map(({ name }) => String(name));
  }

  // Refuses, before anything is read, a relation of the view's name that no
  // load made: not a view, a view that does not read exactly the target and
  // its history, the two that #define reads, or one that shows a column that
  // the target does not store. So a view that a host made over the target
  // alone is not taken for the reader view, which tells the columns that come
  // back. Any other view is the reader view of an older shape of the stream,
  // which the evolve or the swap of the stale target defines again.
  async refuse(connection: SqlServerQueryable): Promise<void> {
    const view = this.qualifiedName;
    const [existing] = await connection.query(
      `SELECT o.[type],
         IIF(EXISTS (SELECT c.[name] FROM sys.columns AS c WHERE c.[object_id] = o.[object_id] EXCEPT SELECT r.[name] FROM sys.columns AS r WHERE r.[object_id] = OBJECT_ID(@target)), 1, 0) AS [strays],
         (SELECT COUNT(DISTINCT d.[referenced_id]) FROM sys.sql_expression_dependencies AS d WHERE d.[referencing_id] = o.[object_id] AND d.[referenced_id] IN (OBJECT_ID(@target), OBJECT_ID(@history))) AS [reads],
         IIF(EXISTS (SELECT 1 FROM sys.sql_expression_dependencies AS d WHERE d.[referencing_id] = o.[object_id] AND (d.[referenced_id] IS NULL OR d.[referenced_id] NOT IN (OBJECT_ID(@target), OBJECT_ID(@history)))), 1, 0) AS [others]
       FROM sys.objects AS o WHERE o.[object_id] = OBJECT_ID(@view)`,
      { view, target: this.#target, history: this.#history },
    );
    if (existing === undefined) return;
    if (
      String(existing.type).trim() !== 'V' ||
      existing.reads !== 2 ||
      existing.others !== 0 ||
      existing.strays !== 0
    )
      throw new TypeError(
        `${view} is not a view of exactly ${this.#target}; drop it or reset the warehouse`,
      );
  }

  // Made only when absent and never replaced by a commit: prepare refused any
  // view not this load's own.
  async describe(connection: SqlServerQueryable): Promise<void> {
    const [existing] = await connection.query(
      `SELECT IIF(OBJECT_ID(@view, N'V') IS NULL, 0, 1) AS [made]`,
      { view: this.qualifiedName },
    );
    if (existing?.made !== 1) await this.#define(connection, 'CREATE');
    await this.#descriptions.write(connection, 'VIEW', marts, this.#name);
  }

  // Defined again with the stream's columns, over a target that evolved or
  // that took the place of another, with its grants and the views over it
  // kept. A column that the stream no longer has stays in the target and
  // leaves the view.
  async replace(connection: SqlServerQueryable): Promise<void> {
    await this.#define(connection, 'CREATE OR ALTER');
    await this.#descriptions.write(connection, 'VIEW', marts, this.#name);
  }

  // CREATE VIEW must be the only statement of its batch, so it runs in a
  // nested sp_executesql: a swap, or a change of shape in place, sets the lock
  // timeout of each statement before it (waitingAtMost of
  // sql-server-connection.ts).
  async #define(
    connection: SqlServerQueryable,
    verb: 'CREATE' | 'CREATE OR ALTER',
  ): Promise<void> {
    const columns = this.#columns.map(quote).join(', ');
    const kept = this.#columns.map((column) => `o.${quote(column)}`);
    await connection.query('EXEC sp_executesql @statement', {
      statement: `${verb} VIEW ${this.qualifiedName} AS SELECT ${columns} FROM ${this.#target} WHERE [committed_in] <= ${position} UNION ALL SELECT ${kept.join(', ')} FROM ${this.#history} AS o WHERE o.[committed_in] <= ${position} AND o.[replaced_in] > ${position}`,
    });
  }
}
