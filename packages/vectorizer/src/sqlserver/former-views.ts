import { DerivedDataset, type FailureType, type Reads } from '@eltjs/elt';
import {
  type SqlServerDestination,
  type SqlServerTable,
  connectDestination,
  inMarts,
  withdrawView,
} from '@eltjs/elt-sqlserver';

// The first member of a vectorizer on SQL Server, which keeps no relation: a
// view in marts at the name of a base table of the vectorizer, such as the
// View of passages that a host declared before it moved to the vectorizer,
// goes with every view over it, deepest first, as dbt drops the relation of a
// model whose materialization changed. It runs before every other member,
// since a view of the host over the old relations of the same names would
// refuse their change: the chunks remake their parts when their declaration
// changed, and elt-sqlserver refuses that while a view over the old parts,
// such as that View, no longer fits them (error 207 of sp_refreshview). A base
// table at the name stays: its own member keeps it.
export class FormerViews extends DerivedDataset<SqlServerTable> {
  readonly name: string;
  readonly relations: readonly string[] = [];
  readonly into: SqlServerDestination;
  readonly #tables: readonly string[];

  // name: the name of the member. tables: the names of the base tables of the
  // vectorizer in marts.
  constructor({
    into,
    name,
    tables,
  }: {
    into: SqlServerDestination;
    name: string;
    tables: readonly string[];
  }) {
    super();
    this.name = name;
    this.into = into;
    this.#tables = Object.freeze([...tables]);
    Object.freeze(this);
  }

  override async reads(): Promise<Reads<SqlServerTable>> {
    return { kind: 'known', datasets: [] };
  }

  override failureType(error: unknown): FailureType {
    return this.into.failureType(error);
  }

  override async refresh(): Promise<void> {
    await using dataSource = connectDestination(this.into);
    for (const table of this.#tables) {
      // Read first: a base table stands at the name on every refresh after
      // the first, withdrawView drops what stands there with DROP VIEW, and
      // it takes the lock of marts, which the refresh of each View takes too.
      const views = await dataSource.query(
        `SELECT 1 AS [view] WHERE OBJECT_ID(@name, N'V') IS NOT NULL`,
        { name: inMarts(table) },
      );
      if (views.length > 0) await withdrawView(dataSource, table);
    }
  }
}
