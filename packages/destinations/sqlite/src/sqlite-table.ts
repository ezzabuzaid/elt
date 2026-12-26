import { hash } from 'node:crypto';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';

import type { Stream } from '@eltjs/elt';
import { Target, requireDescribed, targetFileReads } from '@eltjs/elt';

import { SQLiteColumn, canonical } from './sqlite-column.ts';
import { SQLiteColumns } from './sqlite-columns.ts';
import { identifiers, rawTable } from './sqlite-identifiers.ts';

// A column as SQLite tells it of a stored table.
export type StoredColumn = { readonly name: string; readonly type: string };

// A column that the stream no longer has, as the raw table keeps it: with the
// type of its values, and no key, NOT NULL or CHECK, so that a row without a
// value for it still enters.
const keptDefinition = ({ name, type }: StoredColumn) =>
  `${quoteIdentifier(name)} ${type}`;

const spelled = (name: string, definitions: Iterable<string>) =>
  `${name} (${[...definitions].join(', ')}) STRICT`;

// A reusable target definition. Empty columns mean infer from the Copy's
// stream. The host names only the reader view; the destination keeps the rows
// in the raw table beside it. Both names and the columns' follow the
// destination's naming rule, so a field SQLite would take for another still
// loads.
export class SQLiteTable extends Target {
  // The name readers query: the view of the external schema over the raw table.
  readonly name: string;
  // The table that the commits of the target write.
  readonly raw: string;
  readonly columns: readonly SQLiteColumn[];

  constructor(name: string, columns?: readonly SQLiteColumn[]) {
    const view = identifiers.reader(name);
    if (
      columns !== undefined &&
      (!Array.isArray(columns) ||
        columns.length === 0 ||
        !columns.every((column) => column instanceof SQLiteColumn))
    )
      throw new TypeError('A table requires at least one SQLite column');
    super(targetFileReads(columns ?? []));
    this.name = view;
    this.raw = rawTable(view);
    this.columns = Object.freeze(
      identifiers
        .columns(columns ?? [])
        .map(([column, stored]) => column.named(stored)),
    );
    Object.freeze(this);
  }

  resolve(stream: Stream): SQLiteTable {
    if (this.columns.length === 0)
      return new SQLiteTable(
        this.name,
        SQLiteColumns.fromSchema(stream.jsonSchema),
      );
    requireDescribed(stream, this.columns);
    return this;
  }

  // SQLite takes names that differ only in ASCII case for one, so one raw
  // table has one location.
  get location(): string {
    return identifiers.key(this.raw);
  }

  // A reload's hidden target, beside the target and invisible to readers.
  get hiddenName(): string {
    return `_elt_next_${hash('sha256', this.location)}`;
  }

  get quotedRaw(): string {
    return quoteIdentifier(this.raw);
  }

  get createTableSQL(): string {
    return `CREATE TABLE IF NOT EXISTS ${this.definition(this.quotedRaw)}`;
  }

  // The definition of each column of the raw table, the stream's and then the
  // destination's own, by the name as SQLite compares it.
  #definitions(): Map<string, string> {
    if (this.columns.length === 0)
      throw new TypeError('Resolve inferred columns before creating a table');
    return new Map([
      ...this.columns.map(
        ({ name, definition }) => [identifiers.key(name), definition] as const,
      ),
      [
        'loaded_at',
        `"loaded_at" TEXT NOT NULL${canonical('timestamp', '"loaded_at"')}`,
      ],
      ['committed_in', '"committed_in" INTEGER NOT NULL'],
      ['_elt_row_hash', '"_elt_row_hash" TEXT'],
    ]);
  }

  // A table named name with these columns, and then the kept ones, which the
  // stream no longer has, as CREATE TABLE spells it.
  definition(name: string, kept: readonly StoredColumn[] = []): string {
    return spelled(name, [
      ...this.#definitions().values(),
      ...kept.map(keptDefinition),
    ]);
  }

  // The definition that a table which stores these columns, in this order, has
  // when it fits: its columns that the stream no longer has are kept ones, and
  // a column that it lacks comes last.
  fitting(name: string, stored: readonly StoredColumn[]): string {
    const lacking = this.#definitions();
    const definitions = stored.map((column) => {
      const key = identifiers.key(column.name);
      const definition = lacking.get(key) ?? keptDefinition(column);
      lacking.delete(key);
      return definition;
    });
    return spelled(name, [...definitions, ...lacking.values()]);
  }
}
