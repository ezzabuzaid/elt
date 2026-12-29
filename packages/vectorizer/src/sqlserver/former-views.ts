import {
  DerivedDataset,
  type FailureType,
  type Reads,
  type RefreshTrigger,
  knownReads,
} from '@eltjs/elt';
import {
  type SqlServerDestination,
  type SqlServerTable,
  connectDestination,
  holdClaim,
  inMarts,
  marts,
  sameDatabase,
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
  readonly #sourceName: string;

  // name: the name of the member. tables: the names of the base tables of the
  // vectorizer in marts. sourceName: the relation of the source rows, with its
  // schema.
  constructor({
    into,
    name,
    tables,
    sourceName,
  }: {
    into: SqlServerDestination;
    name: string;
    tables: readonly string[];
    sourceName: string;
  }) {
    super();
    this.name = name;
    this.into = into;
    this.#tables = Object.freeze([...tables]);
    this.#sourceName = sourceName;
    Object.freeze(this);
  }

  // The source, though no refresh reads its rows: while the source is failed,
  // the members that make the base tables are skipped, so the views that those
  // tables replace stay too.
  override async reads({
    among,
  }: {
    readonly among: readonly DerivedDataset<SqlServerTable>[];
  }): Promise<Reads<SqlServerTable>> {
    return knownReads({
      into: this.into,
      inputs: [{ into: this.into, relations: [this.#sourceName] }],
      among,
      sameStore: sameDatabase,
      key: (name) => name.toLowerCase(),
    });
  }

  // It has no row in derived_status, since it makes no data.
  override async skip(): Promise<void> {}

  override async definition(): Promise<string> {
    return JSON.stringify(this.#tables);
  }

  override failureType(error: unknown): FailureType {
    return this.into.failureType(error);
  }

  override async refresh({
    trigger,
  }: {
    readonly trigger: RefreshTrigger;
  }): Promise<void> {
    await using dataSource = connectDestination(this.into);
    for (const table of this.#tables) {
      // Read first: a base table stands at the name on every refresh after
      // the first, withdrawView drops what stands there with DROP VIEW, and
      // it takes the lock of marts, which the refresh of each View takes too.
      const views = await dataSource.query(
        `SELECT 1 AS [view] WHERE OBJECT_ID(@name, N'V') IS NOT NULL`,
        { name: inMarts(table) },
      );
      if (views.length > 0)
        await dataSource.transaction(async (transaction) => {
          await holdClaim(transaction, trigger.claim, `${marts}.${table}`);
          await withdrawView(transaction, table);
        });
    }
  }
}
