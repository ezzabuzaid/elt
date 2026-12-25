import { createHash, hash } from 'node:crypto';

import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { EncodedValue } from './sql-server-column.ts';
import { type StoredColumn, storedColumns } from './sql-server-fit.ts';
import { identifiers, quote } from './sql-server-identifiers.ts';
import { expireBefore, minValid } from './sql-server-numbering.ts';
import { inWarehouse } from './sql-server-schemas.ts';
import { forgetShapes, recordShapes } from './sql-server-shapes.ts';

// The rows of a target that commits replaced or removed, each with the
// number of the commit that did, as in elt-postgresql. Each column has the
// type of the target's column of the same name; the row number of the target
// is not kept (ADR 0003). Its name is the first 40 hex digits of the
// SHA-256 of the target's qualified name, so whoever names a target names
// its history.
export class TargetHistory {
  readonly name: string;

  constructor(target: string) {
    this.name = `_elt_history_${hash('sha256', target).slice(0, 40)}`;
  }

  get qualifiedName(): string {
    return inWarehouse(this.name);
  }

  // Made with the target, with the target's columns, none NOT NULL.
  async create(connection: SqlServerQueryable, target: string): Promise<void> {
    const columns = await keptOf(connection, target);
    const [history] = await connection.query(
      `DECLARE @existed int = IIF(OBJECT_ID(@history, N'U') IS NULL, 0, 1);
       IF @existed = 0
       BEGIN
         CREATE TABLE ${this.qualifiedName} (${[...columns.map(({ name, type }) => `${quote(name)} ${type} NULL`), '[replaced_in] bigint NOT NULL'].join(', ')});
         CREATE INDEX ${quote(`${this.name}_replaced`)} ON ${this.qualifiedName} ([replaced_in]);
       END;
       SELECT @existed AS [existed];`,
      { history: this.qualifiedName },
    );
    if (history?.existed !== 1)
      await recordShapes(connection, this.name, columns);
  }

  // Takes the shape of table, the target as a change of shape leaves it or
  // the table that is to replace it: each column that table adds enters,
  // nullable, a column that table drops stays, and a column that a widening
  // changes takes the new type, which keeps each value. A column whose name
  // changes only its case is the same column to SQL Server. The history holds
  // one type for each column, and one shape for a nested one, so when table
  // changes one that it keeps in another way, it drops itself and gives
  // 'retyped': the caller then expires each position before the change, which
  // only its rows read.
  async follow(
    connection: SqlServerQueryable,
    table: string,
  ): Promise<'follows' | 'retyped'> {
    return this.#take(connection, await keptOf(connection, table));
  }

  // Takes the shape of a table of the columns next.
  async #take(
    connection: SqlServerQueryable,
    next: readonly StoredColumn[],
  ): Promise<'follows' | 'retyped'> {
    const kept = new Map(
      (await storedColumns(connection, this.qualifiedName)).map((column) => [
        identifiers.key(column.name),
        column,
      ]),
    );
    if (kept.size === 0) return 'follows';
    const changed = next.flatMap((to) => {
      const from = kept.get(identifiers.key(to.name));
      return from !== undefined &&
        (from.type !== to.type || from.shape !== to.shape)
        ? [{ from, to }]
        : [];
    });
    if (changed.some(({ from, to }) => !keeps(from, to))) {
      await connection.query(`DROP TABLE ${this.qualifiedName}`, {});
      await forgetShapes(connection, this.name);
      return 'retyped';
    }
    for (const { from, to } of changed)
      await connection.query(
        `ALTER TABLE ${this.qualifiedName} ALTER COLUMN ${quote(from.name)} ${to.type} NULL`,
        {},
      );
    const added = next.filter(({ name }) => !kept.has(identifiers.key(name)));
    if (added.length > 0)
      await connection.query(
        `ALTER TABLE ${this.qualifiedName} ADD ${added.map(({ name, type }) => `${quote(name)} ${type} NULL`).join(', ')}`,
        {},
      );
    if (changed.length > 0 || added.length > 0) {
      const names = new Set(next.map(({ name }) => identifiers.key(name)));
      await recordShapes(connection, this.name, [
        ...kept
          .values()
          .filter(({ name }) => !names.has(identifiers.key(name))),
        ...next,
      ]);
    }
    return 'follows';
  }

  // Runs changes, a statement that changes or removes rows of target and
  // outputs deleted.*, and keeps each row it output that target stored, as
  // replaced in commit replacedIn, in the same statement (ADR 0005). An
  // insert outputs a deleted row of nulls, which it does not keep. The
  // history first follows target, to which a host can add a column between two
  // loads. When a host changed a type that the history cannot follow, each
  // position before the commit expires. Gives whether it kept a row or expired
  // a position, so whether the commit must keep its number.
  async keep(
    connection: SqlServerQueryable,
    replacedIn: number,
    target: string,
    changes: string,
    params: Readonly<Record<string, string>>,
  ): Promise<boolean> {
    const stored = await keptOf(connection, target);
    const retyped = (await this.#take(connection, stored)) === 'retyped';
    if (retyped) {
      await expireBefore(connection, replacedIn, 'type');
      await this.create(connection, target);
    }
    const columns = stored.map(({ name }) => quote(name));
    const [kept] = await connection.query(
      `INSERT INTO ${this.qualifiedName} (${[...columns, '[replaced_in]'].join(', ')})
       SELECT ${[...columns.map((column) => `[_elt_old].${column}`), 'CAST(@replacedIn AS bigint)'].join(', ')}
       FROM (${changes}) AS [_elt_old] WHERE [_elt_old].[committed_in] IS NOT NULL;
       SELECT @@ROWCOUNT AS [kept];`,
      { ...params, replacedIn: String(replacedIn) },
    );
    return retyped || Number(kept?.kept) > 0;
  }

  // Deletes the rows of target that where selects, in commit replacedIn, and
  // keeps them in the same statement. where is a condition over the columns
  // of target. Gives what keep gives.
  remove(
    connection: SqlServerQueryable,
    replacedIn: number,
    target: string,
    where: string,
    params: Readonly<Record<string, string>>,
  ): Promise<boolean> {
    return this.keep(
      connection,
      replacedIn,
      target,
      `DELETE FROM ${target} OUTPUT deleted.* WHERE ${where}`,
      params,
    );
  }

  // Deletes the rows that only a reading before min_valid reads, which the
  // retention left, once the history exists.
  async expire(connection: SqlServerQueryable): Promise<void> {
    await connection.query(
      `IF OBJECT_ID(@history, N'U') IS NOT NULL DELETE FROM ${this.qualifiedName} WHERE [replaced_in] <= CAST(@kept AS bigint)`,
      {
        history: this.qualifiedName,
        kept: String(await minValid(connection)),
      },
    );
  }
}

// The columns of table that its history keeps: all but the row number.
const keptOf = async (
  connection: SqlServerQueryable,
  table: string,
): Promise<readonly StoredColumn[]> =>
  (await storedColumns(connection, table)).filter(
    ({ name }) => name !== '_elt_row',
  );

// Whether a history that holds the values of from holds them as the column to:
// a value of one shape is none of another, nor of a scalar.
const keeps = (from: StoredColumn, to: StoredColumn): boolean =>
  from.shape === to.shape &&
  (from.type === to.type || widens(from.type, to.type));

// Whether ALTER COLUMN from type from to type to maps each old value to one
// value of the new type exactly, with no loss: a widening, as in
// elt-postgresql, with the types that SQL Server declares and converts.
// Text keeps the exact form of a number, a bit, a date, a time and a
// decimal, but not of a float, whose conversion keeps 6 digits, nor of
// bytes. A bigint fits a decimal with 19 digits before its point, a
// date a datetime2, a time more digits of its fraction, and a decimal more
// digits on each side of its point. bigint does not widen to float: past
// 2^53 it loses digits.
function widens(from: string, to: string): boolean {
  const [was, now] = [typeOf(from), typeOf(to)];
  if (to === 'nvarchar(max)')
    return [
      'bigint',
      'bit',
      'date',
      'decimal',
      'datetime2',
      'datetimeoffset',
      'time',
    ].includes(was.name);
  if (was.name === 'bigint' && now.name === 'decimal')
    return now.precision - now.scale >= 19;
  if (was.name === 'date' && now.name === 'datetime2') return true;
  if (was.name !== now.name) return false;
  if (was.name === 'decimal')
    return (
      now.scale >= was.scale &&
      now.precision - now.scale >= was.precision - was.scale
    );
  return (
    ['datetime2', 'datetimeoffset', 'time'].includes(was.name) &&
    now.precision > was.precision
  );
}

// A type as SQL Server spells it in sys.columns: its name, and its
// precision and scale, or its fraction digits as its precision.
function typeOf(type: string) {
  const [, name = type, precision = '0', scale = '0'] =
    /^(\w+)(?:\((\d+)(?:,(\d+))?\))?$/.exec(type) ?? [];
  return { name, precision: Number(precision), scale: Number(scale) };
}

// The SHA-256 of the values of a staged row, which names its version, as in
// elt-postgresql: each value that is not null counts with its column's name,
// so a column the stream adds, null in each stored row, makes no new
// version. Bytes count as themselves, a string as its text, which is the JSON
// text of a nested value, and a number or a boolean as its JSON.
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
