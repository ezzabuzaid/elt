import { CheckpointStore, type Engine } from '@zukhruf/checkpoint';
import { SqlServerDatabase as CheckpointDatabase } from '@zukhruf/database/sqlserver';
import type { MssqlDataSource } from '@zukhruf/sql/mssql';

import {
  type Claim,
  type CopyConfiguration,
  Destination,
  type Destinations,
  type FailureType,
  type FileStorage,
  type Load,
  type PipelineClock,
  parsePosition,
  positionsAfter,
} from '@eltjs/elt';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerAppendWriter } from './sql-server-append-writer.ts';
import { type SqlServerReading, readAsOf } from './sql-server-as-of.ts';
import type { SqlServerColumn } from './sql-server-column.ts';
import { SqlServerColumns } from './sql-server-columns.ts';
import type { SqlServerLogin } from './sql-server-connection.ts';
import { SqlServerDeduplicatingWriter } from './sql-server-deduplicating-writer.ts';
import { failureType } from './sql-server-failure-type.ts';
import { SqlServerFiles } from './sql-server-files.ts';
import { identifiers } from './sql-server-identifiers.ts';
import { SqlServerLineage } from './sql-server-lineage.ts';
import { type SqlServerLoad, openSqlServerLoad } from './sql-server-load.ts';
import { readNumbering, sqlServerDatabase } from './sql-server-numbering.ts';
import { SqlServerOverwriteDeduplicatingWriter } from './sql-server-overwrite-deduplicating-writer.ts';
import { SqlServerOverwriteWriter } from './sql-server-overwrite-writer.ts';
import { warehouse as schema } from './sql-server-schemas.ts';
import { SqlServerTable } from './sql-server-table.ts';
import { warehouse } from './sql-server-warehouse.ts';
import type { SqlServerWriter } from './sql-server-writer.ts';

// The private fields of a SqlServerDestination that the functions of this
// module read. The class gives them in its static block, so its type shows no
// member of this package's own.
type Bridge = {
  database: (destination: SqlServerDestination) => SqlServerDatabase;
  login: (destination: SqlServerDestination) => SqlServerLogin;
};
const unloaded = (): never => {
  throw new Error('The SqlServerDestination class has not loaded');
};
const bridge: Bridge = { database: unloaded, login: unloaded };

// Loads into the database of a login: each target is a reader view in marts
// over a raw table in _warehouse, as in elt-postgresql (ADR 0001). The login
// carries credentials, so it stays private and out of location(), which is
// persisted with checkpoints.
// The copies' checkpoints live in _warehouse, on the load's data source, so
// a stage commits its rows in the write of the checkpoint commit (ADR 0038,
// ADR 0022).
export class SqlServerDestination extends Destination<
  SqlServerTable,
  'sqlserver'
> {
  readonly supportedDestinationSyncModes = Object.freeze([
    'append',
    'overwrite',
    'append_dedup',
    'overwrite_dedup',
  ] as const);
  // How long the history keeps a position readable: 30 days unless set. The
  // destinations of one database share one numbering, so the shortest
  // retention among them decides.
  readonly retention: Temporal.Duration;
  readonly #database: SqlServerDatabase;
  readonly #login: SqlServerLogin;

  static {
    bridge.database = (destination) => destination.#database;
    bridge.login = (destination) => destination.#login;
  }

  constructor({
    login,
    retention = Temporal.Duration.from({ days: 30 }),
  }: {
    login: SqlServerLogin;
    retention?: Temporal.Duration;
  }) {
    super();
    if (retention.sign < 0)
      throw new RangeError(
        `Retention ${retention.toString()} must not be negative`,
      );
    this.#database = new SqlServerDatabase(login);
    this.#login = login;
    this.retention = retention;
    Object.freeze(this);
  }

  // SQL Server compares names without case, so one raw table has one
  // location.
  override location(target: SqlServerTable): string {
    return identifiers.key(target.raw);
  }

  // Where the pipeline records what the derived datasets of the database are
  // made from (ADR 0065 of @eltjs/elt).
  lineage(): SqlServerLineage {
    return new SqlServerLineage(() => this.#database.dataSource());
  }

  // One data source for the whole run; each commit is its own transaction,
  // numbered in the numbering that the destinations of the database share.
  override async load(owner: {
    clock: PipelineClock;
    connection: string;
  }): Promise<Load<SqlServerTable, 'sqlserver'>> {
    const load = await openSqlServerLoad(
      this.#database,
      { connector: owner.connection },
      { clock: owner.clock, retention: this.retention },
    );
    return {
      checkpoints: new CheckpointStore(
        new CheckpointDatabase(load.dataSource, { schema }),
      ),
      prepare: (configuration, target, binding) =>
        this.createWriter(configuration, target).prepare(load, binding),
      [Symbol.asyncDispose]: () => load[Symbol.asyncDispose](),
    };
  }

  override async checkpoints(): Promise<
    AsyncDisposable & { readonly store: CheckpointStore<'sqlserver'> }
  > {
    const dataSource = this.#database.dataSource();
    try {
      await warehouse.check(dataSource);
      return {
        store: new CheckpointStore(
          new CheckpointDatabase(dataSource, { schema }),
        ),
        [Symbol.asyncDispose]: () => dataSource[Symbol.asyncDispose](),
      };
    } catch (error) {
      await dataSource[Symbol.asyncDispose]();
      throw error;
    }
  }

  override failureType(error: unknown): FailureType {
    return failureType(error);
  }

  // The positions of the database after a position, ascending, or all of
  // them; each one, `${epoch}:${number}`, names a commit where no pass of the
  // database is half read. A position of another epoch, or past the newest
  // commit, is expired.
  async positions(
    after?: string,
  ): Promise<readonly string[] | { readonly expired: string }> {
    const since =
      after === undefined ? undefined : parsePosition(after, sqlServerDatabase);
    await using dataSource = this.#database.dataSource();
    return positionsAfter(
      await readNumbering(dataSource),
      since,
      sqlServerDatabase,
    );
  }

  // The database as of a position, or as of its newest one, read through the
  // reader views: { expired } for a position of another epoch, past the
  // newest commit or before min_valid, and a TypeError for one inside a pass
  // or not a position.
  reading(
    position?: string,
  ): Promise<SqlServerReading | { readonly expired: string }> {
    return readAsOf(this.#database, position);
  }

  // A file storage in the database of this destination, which a copy gives
  // to .store() and a DocumentText reads.
  files(): FileStorage {
    return new SqlServerFiles(this.#database);
  }

  table(
    name: string,
    configure?: (columns: SqlServerColumns) => readonly SqlServerColumn[],
  ): SqlServerTable {
    return new SqlServerTable(name, configure?.(new SqlServerColumns()));
  }

  override createWriter(
    configuration: CopyConfiguration,
    target: SqlServerTable,
  ): SqlServerWriter {
    this.validateConfiguration(configuration, target);
    if (!(target instanceof SqlServerTable))
      throw new TypeError('SQL Server requires SQL Server table targets');
    const table = target.resolve(configuration.stream);
    switch (configuration.destinationSyncMode) {
      case 'append':
        return new SqlServerAppendWriter(
          configuration,
          this.#database,
          table,
          this.retention,
        );
      case 'overwrite':
        return new SqlServerOverwriteWriter(
          configuration,
          this.#database,
          table,
          this.retention,
        );
      case 'append_dedup':
        return new SqlServerDeduplicatingWriter(
          configuration,
          this.#database,
          table,
          this.retention,
        );
      case 'overwrite_dedup':
        return new SqlServerOverwriteDeduplicatingWriter(
          configuration,
          this.#database,
          table,
          this.retention,
        );
    }
  }
}

// Whether destination loads into the database of into: the same login, so
// the relations of the one are the relations of the other. Two logins of one
// database, such as those of two users, count as two databases (ADR 0022).
export function sameDatabase(
  destination: Destinations<SqlServerTable>[Engine],
  into: SqlServerDestination,
): boolean {
  if (!(destination instanceof SqlServerDestination)) return false;
  const one = bridge.login(destination);
  const other = bridge.login(into);
  return (
    one.server === other.server &&
    one.port === other.port &&
    one.database === other.database &&
    one.trustServerCertificate === other.trustServerCertificate &&
    sameSignIn(one.signIn, other.signIn)
  );
}

function sameSignIn(
  one: SqlServerLogin['signIn'],
  other: SqlServerLogin['signIn'],
): boolean {
  if (one.kind === 'password')
    return other.kind === 'password' && one.user === other.user;
  return other.kind === 'credential' && one.credential === other.credential;
}

// Opens the load of a computed dataset into the database of destination. The
// index does not export it, so another package gets a data source only.
export function openDatasetLoad(
  destination: SqlServerDestination,
  {
    dataset,
    claim,
    clock,
  }: { dataset: string; claim: Claim; clock: PipelineClock },
): Promise<SqlServerLoad> {
  return openSqlServerLoad(
    bridge.database(destination),
    { dataset, claim },
    { clock, retention: destination.retention },
  );
}

// A data source of the database of destination, with XACT_ABORT ON, for a
// derived dataset. The owner disposes it.
export function connectDestination(
  destination: SqlServerDestination,
): MssqlDataSource {
  return bridge.database(destination).dataSource();
}
