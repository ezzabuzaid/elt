import { hash } from 'node:crypto';

import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { DatasetIndex } from '@eltjs/elt';

import { identifiers, quote } from './sql-server-identifiers.ts';

// The build of a DiskANN vector index, the one kind of vector index that
// SQL Server makes. SQL Server takes no options for its build.
export type DiskAnn = { readonly method: 'diskann' };

// The build of a DiskANN index, as hnsw() of elt-postgresql declares the
// build of an HNSW index.
export function diskAnn(): DiskAnn {
  return Object.freeze({ method: 'diskann' });
}

// An index that the destination keeps on one of its tables, in the
// declaration of elt: an ordinary nonclustered index over key columns, or a
// DiskANN vector index over one vector column with the metric of its search.
export type SqlServerTableIndex = DatasetIndex<
  'nonclustered',
  { readonly build: DiskAnn }
>;

// An index that a computed dataset declares on one of its tables: only a
// nonclustered one. Its tables live in _warehouse, where no reader of marts
// can search a vector index, and VECTOR_SEARCH uses a vector index only on a
// base table, so a vector index belongs on a base table in marts that its
// owner keeps, such as the passage vectors of a vectorizer (ADR 0014).
export type SqlServerIndex = Exclude<
  SqlServerTableIndex,
  { readonly type: 'vector' }
>;

// The start of the name of each index that the destination manages. A
// person's own index has another name, so the destination never drops it.
const managed = 'ix_elt_';

// The declared indexes of one table, each under a name that the destination
// derives from its declaration, so a changed declaration is another index.
// reconcile brings the table to them in place, with no make of the table
// again and no recompute. A computed dataset keeps its tables' indexes with
// it; the owner of a base table of its own, such as a member of a
// vectorizer, keeps that table's indexes with it.
export class TableIndexes {
  readonly #table: string;
  // The statement that makes each declared index, by its name.
  readonly #declared: ReadonlyMap<string, string>;

  // Refuses an index that the table cannot have, before anything is made: a
  // column that the table does not have, a vector index on a column that is
  // not a vector, and an index key that SQL Server refuses (error 1919 for a
  // (max) type, 1978 for a vector). owner names who declares the indexes in
  // each refusal, such as Computed dataset docs; columns are the columns of
  // table with their SQL Server types.
  constructor({
    owner,
    table,
    columns,
    indexes,
  }: {
    owner: string;
    table: string;
    columns: readonly { readonly name: string; readonly type: string }[];
    indexes: readonly SqlServerTableIndex[];
  }) {
    const column = (name: string) => {
      const found = columns.find(
        (declared) => identifiers.key(declared.name) === identifiers.key(name),
      );
      if (found === undefined)
        throw new TypeError(
          `${owner} declares an index on ${name}, which ${table} does not have`,
        );
      return found;
    };
    this.#table = table;
    this.#declared = new Map(
      indexes.map((index) => {
        if (index.type === 'vector') {
          const { name, type } = column(index.column);
          if (!type.startsWith('vector('))
            throw new TypeError(
              `${owner} declares a vector index on ${name}, which is ${type}, not a vector`,
            );
          const indexName = derivedName(['vector', name, index.metric]);
          return [
            indexName,
            `CREATE VECTOR INDEX ${quote(indexName)} ON ${table} (${quote(name)}) WITH (METRIC = '${index.metric}', TYPE = 'DiskANN')`,
          ];
        }
        const keys = index.columns.map((key) => {
          const { name, type } = column(key);
          if (type.endsWith('(max)') || type.startsWith('vector('))
            throw new TypeError(
              `${owner} cannot make ${name} an index key: SQL Server refuses a column of type ${type} as one`,
            );
          return name;
        });
        const indexName = derivedName(['nonclustered', ...keys]);
        return [
          indexName,
          `CREATE NONCLUSTERED INDEX ${quote(indexName)} ON ${table} (${keys.map(quote).join(', ')})`,
        ];
      }),
    );
    Object.freeze(this);
  }

  // Drops each managed index of the table that is no longer declared, then
  // makes each declared index that the table does not have. Each statement
  // runs outside a transaction, since SQL Server makes a vector index only
  // there (error 574); a reconcile that stops between two of them makes the
  // rest the next time.
  async reconcile(connection: SqlServerQueryable): Promise<void> {
    const stored = new Set(
      (
        await connection.query(
          `SELECT [name] FROM sys.indexes WHERE [object_id] = OBJECT_ID(@table) AND [name] LIKE N'${managed.replaceAll('_', '[_]')}%'`,
          { table: this.#table },
        )
      ).map(({ name }) => String(name)),
    );
    for (const name of stored)
      if (!this.#declared.has(name))
        await connection.query(
          `DROP INDEX ${quote(name)} ON ${this.#table}`,
          {},
        );
    for (const [name, statement] of this.#declared)
      if (!stored.has(name)) await connection.query(statement, {});
  }
}

// The name of an index: the managed prefix and the first 16 hex digits of the
// SHA-256 of its declaration.
const derivedName = (declaration: readonly string[]) =>
  `${managed}${hash('sha256', JSON.stringify(declaration)).slice(0, 16)}`;
