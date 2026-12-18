import type { SqlServerDataSource } from '@zukhruf/sql/mssql';
import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import type { PipelineClock } from '@eltjs/elt';
import type { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { transaction } from './sql-server-connection.ts';
import {
  type LoadOwner,
  closeLoad,
  commitNumber,
  databaseCopy,
  giveEpoch,
  openLoad,
} from './sql-server-numbering.ts';
import {
  inWarehouse,
  warehouse as warehouseSchema,
} from './sql-server-schemas.ts';
import { loads, warehouse } from './sql-server-warehouse.ts';

// The names of the stage tables of a load's writers in _warehouse, each
// followed by the id of the load and the hash of the target.
export const stagePrefix = '_elt_stage_';
export const reloadStagePrefix = '_elt_reload_stage_';

// A run's data source of the database, and its record in the numbering of
// the database: open from the start of the load until it is disposed, with a
// number for each commit. The stage of each stream is a table of _warehouse,
// so any connection of the data source reads it. No transaction stays open
// between commits.
export class SqlServerLoad implements AsyncDisposable {
  readonly dataSource: SqlServerDataSource;
  readonly #clock: PipelineClock;
  readonly #retention: Temporal.Duration;
  readonly #owner: LoadOwner;
  // The id of the load in _elt_loads, which names its stage tables.
  readonly id: string;
  // When the load began, which each row it writes keeps in loaded_at.
  readonly loadedAt: string;

  constructor(
    dataSource: SqlServerDataSource,
    owner: LoadOwner,
    { clock, retention }: Retaining,
    id: string,
    loadedAt: Date,
  ) {
    this.dataSource = dataSource;
    this.#clock = clock;
    this.#retention = retention;
    this.#owner = owner;
    this.id = id;
    this.loadedAt = loadedAt.toISOString();
  }

  // A transaction that is a commit of this load, with its number.
  commit<T>(
    work: (transaction: SqlServerQueryable, committedIn: number) => Promise<T>,
  ): Promise<T> {
    return transaction(this.dataSource, async (inside) =>
      work(inside, await this.number(inside)),
    );
  }

  // The number of a commit of this load, taken inside the commit's
  // transaction, so a transaction that takes none is no commit.
  number(transaction: SqlServerQueryable): Promise<number> {
    return commitNumber(
      transaction,
      { load: this.id, owner: this.#owner },
      new Date(this.#clock.Date.now()),
      this.#retention,
    );
  }

  async [Symbol.asyncDispose](): Promise<void> {
    try {
      await closeLoad(
        this.dataSource,
        this.id,
        new Date(this.#clock.Date.now()),
      );
    } finally {
      await this.dataSource[Symbol.asyncDispose]();
    }
  }
}

// Checks the engine and the row versioning of the database first, so a
// database that the destination cannot load fails before a row is read,
// then the warehouse that the host applied: a load makes none of it. The
// stage tables of a load that is no longer open, such as one whose process
// ended, go.
export async function openSqlServerLoad(
  database: SqlServerDatabase,
  owner: LoadOwner,
  retaining: Retaining,
): Promise<SqlServerLoad> {
  const dataSource = database.dataSource();
  try {
    const loadedAt = new Date(retaining.clock.Date.now());
    const mark = await databaseCopy(dataSource);
    await warehouse.check(dataSource);
    await giveEpoch(dataSource, mark);
    const id = await openLoad(dataSource, owner, loadedAt);
    await dropStaleStages(dataSource);
    return new SqlServerLoad(dataSource, owner, retaining, id, loadedAt);
  } catch (error) {
    await dataSource[Symbol.asyncDispose]();
    throw error;
  }
}

// What a load keeps of its destination: the clock that dates it, and how
// long the history keeps a position readable.
type Retaining = {
  readonly clock: PipelineClock;
  readonly retention: Temporal.Duration;
};

// Drops each stage table in _warehouse whose load the numbering no longer
// keeps: a stage is named after its load. A load that a later load of its
// owner closed can still run until its commit is refused, so its stage stays
// until the retention deletes the load.
async function dropStaleStages(dataSource: SqlServerDataSource): Promise<void> {
  const stale = await dataSource.query(
    `SELECT t.[name] FROM sys.tables AS t
     WHERE t.[schema_id] = SCHEMA_ID(@schema)
       AND (LEFT(t.[name], LEN(@stage)) = @stage OR LEFT(t.[name], LEN(@reload)) = @reload)
       AND NOT EXISTS (
         SELECT 1 FROM ${loads} AS l
         WHERE t.[name] IN (@stage + CONVERT(nvarchar(20), l.[id]) + N'_' + RIGHT(t.[name], 40), @reload + CONVERT(nvarchar(20), l.[id]) + N'_' + RIGHT(t.[name], 40)))`,
    { schema: warehouseSchema, stage: stagePrefix, reload: reloadStagePrefix },
  );
  for (const { name } of stale)
    await dataSource.query(
      `DROP TABLE IF EXISTS ${inWarehouse(String(name))}`,
      {},
    );
}
