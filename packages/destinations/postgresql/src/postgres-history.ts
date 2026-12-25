import { createHash, hash } from 'node:crypto';

import { quoteIdentifier } from '@zukhruf/sql/postgres';

import { literal } from './identifier.ts';
import type { EncodedValue } from './postgres-column.ts';
import { type StoredColumn, storedColumns } from './postgres-fit.ts';
import { historyPrefix } from './postgres-identifiers.ts';
import { epochs, expiring } from './postgres-numbering.ts';
import { inWarehouse } from './postgres-schemas.ts';
import type { Queries, Statement } from './postgres-session.ts';
import { recordShapes } from './postgres-shapes.ts';

export const version = '"_elt_row_hash"';

// The rows of a target that commits replaced or removed, each with the number
// of the commit that did, as a SQL Server temporal table keeps them beside its
// current table. Each column has the type and the shape of the target's column
// of the same name, and changes them when the target's does; a column that the
// target drops stays, with its last type. Its name is the first 40 hex digits
// of the SHA-256 of the target's qualified name, so whoever names a target
// names its history.
export class TargetHistory {
  readonly name: string;

  constructor(target: string) {
    this.name = `${historyPrefix}${hash('sha256', target).slice(0, 40)}`;
  }

  get qualifiedName(): string {
    return inWarehouse(this.name);
  }

  // Made with the target, with the target's columns, none NOT NULL: a
  // column that the target drops is NULL in each row kept after. A history
  // that exists follows the target; change gives the number of the commit
  // that changes the target's shape. Gives the history as it then follows
  // the target.
  async create(
    sql: Queries,
    target: string,
    change: () => Promise<number>,
  ): Promise<FollowedHistory> {
    const [columns, history] = await Promise.all([
      storedColumns(sql, target),
      storedColumns(sql, this.qualifiedName),
    ]);
    const kept = history.length === 0 ? columns : history;
    await sql.unsafe(
      [
        ...this.#creating(columns, history),
        ...(rewrites(columns, kept)
          ? this.#expiring(String(Math.trunc(await change())))
          : []),
        ...this.#altering(columns, kept),
      ].join('; '),
    );
    // The history now has each of the target's columns with its type, so a
    // follow in the same transaction would change nothing and expire
    // nothing: a keep after it copies.
    return new FollowedHistory(this.qualifiedName, target, columns, false);
  }

  // As create, as statement text, given the columns the target stores and
  // those the history stored before, none when it did not exist. changedIn
  // is the integer expression of the number of the commit the text runs in.
  // Gives the statements, and the history as they make it follow the target.
  claimed(
    target: string,
    columns: readonly StoredColumn[],
    history: readonly StoredColumn[],
    changedIn: string,
  ): [string[], FollowedHistory] {
    // A history the statements create has the target's columns already.
    const [statements, followed] = this.#followed(
      target,
      columns,
      history.length === 0 ? columns : history,
      changedIn,
    );
    return [[...this.#creating(columns, history), ...statements], followed];
  }

  // The history as it follows the target's shape in the commit changedIn,
  // from the columns of both, which it reads when this is called: the
  // statement that makes it follow, unsent, if the shape changed, and the
  // history as it then follows the target. changedIn is as for claimed.
  async following(
    sql: Queries,
    target: string,
    changedIn: string,
  ): Promise<Following> {
    const [columns, history] = await Promise.all([
      storedColumns(sql, target),
      storedColumns(sql, this.qualifiedName),
    ]);
    const [statements, followed] = this.#followed(
      target,
      columns,
      history,
      changedIn,
    );
    return [
      statements.length === 0 ? [] : [sql.unsafe(statements.join('; '))],
      followed,
    ];
  }

  // The statements that make a history of the columns history follow a
  // target of the columns columns, and the history as they make it follow.
  #followed(
    target: string,
    columns: readonly StoredColumn[],
    history: readonly StoredColumn[],
    changedIn: string,
  ): [string[], FollowedHistory] {
    const rewritten = rewrites(columns, history);
    return [
      [
        ...(rewritten ? this.#expiring(changedIn) : []),
        ...this.#altering(columns, history),
      ],
      new FollowedHistory(this.qualifiedName, target, columns, rewritten),
    ];
  }

  // The statements that make the history when it does not exist, in the shape
  // of a target of the columns columns. history has the columns it stored
  // before, none when it did not exist.
  #creating(
    columns: readonly StoredColumn[],
    history: readonly StoredColumn[],
  ): string[] {
    return [
      `CREATE TABLE IF NOT EXISTS ${this.qualifiedName} (${[...columns.map(({ name, type }) => `${quoteIdentifier(name)} ${type}`), '"replaced_in" INTEGER NOT NULL'].join(', ')})`,
      `CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${this.name}_replaced`)} ON ${this.qualifiedName} ("replaced_in")`,
      ...(history.length === 0 ? recordShapes(this.name, columns) : []),
    ];
  }

  // Expires each position before the commit changedIn, and the rows that
  // only those positions read.
  #expiring(changedIn: string): string[] {
    return [
      expiring(changedIn, 'type'),
      `DELETE FROM ${this.qualifiedName} WHERE "replaced_in" <= ${changedIn}`,
    ];
  }

  // Takes each of the target's columns that the history does not have, and
  // the type and the shape of each target column that differs in it. A
  // widening casts the kept values, so each position still reads. Any other
  // change acts as a rewrite in the commit of the change: each position before
  // it expires, and the rows that only those positions read, which are all the
  // rows, go before the column changes, so it takes its type with no cast.
  // Only a change takes a lock, so a commit that changes no shape waits for no
  // reader.
  #altering(
    columns: readonly StoredColumn[],
    history: readonly StoredColumn[],
  ): string[] {
    const kept = new Map(history.map((column) => [column.name, column]));
    const changed = columns.filter((column) => {
      const had = kept.get(column.name);
      return had?.type !== column.type || had.shape !== column.shape;
    });
    return [
      ...changed.flatMap((target) => {
        const column = quoteIdentifier(target.name);
        const had = kept.get(target.name);
        if (had === undefined)
          return [
            `ALTER TABLE ${this.qualifiedName} ADD COLUMN ${column} ${target.type}`,
          ];
        if (had.type === target.type) return [];
        return [
          `ALTER TABLE ${this.qualifiedName} ALTER COLUMN ${column} TYPE ${target.type} USING ${widens(had, target) ? column : 'NULL'}::${target.type}`,
        ];
      }),
      ...recordShapes(this.name, changed),
    ];
  }

  // The history after it follows the target's shape, in commit replacedIn.
  async #following(
    sql: Queries,
    replacedIn: number,
    target: string,
  ): Promise<FollowedHistory> {
    const [follow, followed] = await this.following(
      sql,
      target,
      String(Math.trunc(replacedIn)),
    );
    await Promise.all(follow);
    return followed;
  }

  // Deletes the rows that only a reading before min_valid reads, which the
  // retention or a change of type left, once the history exists. One
  // statement, so a commit sends it with its others.
  expire(sql: Queries): Statement {
    return sql.unsafe(this.expiry);
  }

  // The text of the statement of expire, which takes no parameters.
  get expiry(): string {
    return `DO $$BEGIN IF to_regclass(${literal(this.qualifiedName)}) IS NOT NULL THEN DELETE FROM ${this.qualifiedName} WHERE "replaced_in" <= coalesce((SELECT "min_valid" FROM ${epochs}), 0); END IF; END$$`;
  }

  // Copies the rows of the target that rows selects into the history, as
  // replaced in commit replacedIn, once the history follows the target's
  // shape. rows is the FROM clause of a SELECT in which "_elt_old" names the
  // target.
  async keep(
    sql: Queries,
    replacedIn: number,
    target: string,
    rows: string,
    params: readonly string[] = [],
  ): Promise<void> {
    const followed = await this.#following(sql, replacedIn, target);
    await Promise.all(followed.keep(sql, replacedIn, rows, params));
  }

  // Deletes the rows of the target that where selects, in commit replacedIn,
  // and keeps them first, once the history follows the target's shape.
  async remove(
    sql: Queries,
    replacedIn: number,
    target: string,
    where: string,
    params: readonly string[] = [],
  ): Promise<void> {
    const followed = await this.#following(sql, replacedIn, target);
    await Promise.all(followed.remove(sql, replacedIn, where, params));
  }
}

// The statements that make a history follow its target, unsent, and the
// history as they make it follow.
export type Following = readonly [readonly Statement[], FollowedHistory];

// A history in a transaction in which it follows its target: it has each
// column of the target, with the target's type, until the target's shape
// changes, so it keeps rows of the target with no read of either.
export class FollowedHistory {
  readonly #history: string;
  readonly #target: string;
  readonly #columns: readonly string[];
  // The commit that it followed in expired each position before it, so it
  // keeps no row, as only those positions would read it.
  readonly #rewritten: boolean;

  constructor(
    history: string,
    target: string,
    columns: readonly StoredColumn[],
    rewritten: boolean,
  ) {
    this.#history = history;
    this.#target = target;
    this.#columns = columns.map(({ name }) => quoteIdentifier(name));
    this.#rewritten = rewritten;
  }

  // The statement that copies the rows of the target that rows selects, as
  // replaced in commit replacedIn, unsent, so a commit sends it with its
  // others. rows is the FROM clause of a SELECT in which "_elt_old" names
  // the target.
  keep(
    sql: Queries,
    replacedIn: number,
    rows: string,
    params: readonly string[] = [],
  ): Statement[] {
    if (this.#rewritten) return [];
    return [
      sql.unsafe(
        `INSERT INTO ${this.#history} (${this.#columns.join(', ')}, "replaced_in") SELECT ${this.#columns.map((column) => `"_elt_old".${column}`).join(', ')}, ${Math.trunc(replacedIn)} ${rows}`,
        [...params],
      ),
    ];
  }

  // The statements that delete the rows of the target that where selects, in
  // commit replacedIn, and keep them first, unsent, so a commit sends them
  // with its others. where is a WHERE clause over the target named
  // "_elt_old", or nothing for every row.
  remove(
    sql: Queries,
    replacedIn: number,
    where: string,
    params: readonly string[] = [],
  ): Statement[] {
    return [
      ...this.keep(
        sql,
        replacedIn,
        `FROM ${this.#target} AS "_elt_old"${where}`,
        params,
      ),
      sql.unsafe(`DELETE FROM ${this.#target} AS "_elt_old"${where}`, [
        ...params,
      ]),
    ];
  }
}

// Whether a history of the columns history cannot follow a target of the
// columns columns by widenings alone.
function rewrites(
  columns: readonly StoredColumn[],
  history: readonly StoredColumn[],
): boolean {
  const kept = new Map(history.map((column) => [column.name, column]));
  return columns.some((column) => {
    const had = kept.get(column.name);
    return had !== undefined && !widens(had, column);
  });
}

// Whether a change of a column from from to to, if it is one, maps each old
// value to one value of the new type exactly, with no loss: a widening. Table
// formats that change a column's type in place allow only these, and read
// the past with its own schema, which one Postgres view cannot: Delta Lake's
// type widening (byte to short to int to long, float to double, decimal
// precision up, date to timestamp_ntz), Iceberg's promotions (int to long,
// float to double, decimal precision up), BigQuery's change to a less
// restrictive type, and Snowflake's longer VARCHAR and larger NUMBER. Every
// scalar has an exact text form, so each scalar type widens to text. bigint
// does not widen to double precision: past 2^53 it loses digits, and
// Databricks refuses long to double too. No shape widens to another, since a
// struct has exactly its declared fields.
function widens(from: StoredColumn, to: StoredColumn): boolean {
  if (from.shape !== to.shape) return false;
  return (
    from.type === to.type ||
    to.type === 'text' ||
    widenings.get(from.type) === to.type
  );
}

// The widenings between the types the destination declares, as Postgres
// spells them, other than to text.
const widenings: ReadonlyMap<string, string> = new Map([
  ['bigint', 'numeric'],
  ['date', 'timestamp without time zone'],
]);

// The SHA-256 of the values of a staged row, which names its version: a
// commit that finds the stored row with the same hash leaves it as it is.
// Each value that is not null counts with its column's name, so a column the
// stream adds, null in each stored row, makes no new version.
export function rowHash(
  columns: readonly { readonly name: string }[],
  values: readonly (EncodedValue | Uint8Array)[],
): string {
  const digest = createHash('sha256');
  const add = (tag: string, data: string | Uint8Array) => {
    digest.update(`${tag}${Buffer.byteLength(data)}:`);
    digest.update(data);
  };
  columns.forEach((column, index) => {
    const value = values[index];
    if (value === null || value === undefined) return;
    add('c', column.name);
    if (value instanceof Uint8Array) add('b', value);
    else if (typeof value === 'string') add('t', value);
    else add('j', JSON.stringify(value));
  });
  return digest.digest('hex');
}
