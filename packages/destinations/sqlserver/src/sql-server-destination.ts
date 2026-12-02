import {
  SqlServerCheckpointStore,
  type SqlServerWrite,
} from '@zukhruf/checkpoint/sqlserver';
import { SqlServerDeclaration } from '@zukhruf/schema-drift/sqlserver';

import {
  type CopyConfiguration,
  Destination,
  type FailureType,
  type FileStorage,
  type Load,
  type PipelineClock,
  parsePosition,
  positionsAfter,
} from '@eltjs/elt';
import {
  type SqlServerConnection,
  SqlServerDatabase,
} from '@eltjs/sdk-microsoft-sql-server';

import { SqlServerAppendWriter } from './sql-server-append-writer.ts';
import { type SqlServerReading, readAsOf } from './sql-server-as-of.ts';
import {
  checkpointSession,
  sqlServerSession,
} from './sql-server-checkpoint-session.ts';
import type { SqlServerColumn } from './sql-server-column.ts';
import { SqlServerColumns } from './sql-server-columns.ts';
import {
  type SqlServerLogin,
  connect,
  makeSchema,
} from './sql-server-connection.ts';
import { SqlServerDeduplicatingWriter } from './sql-server-deduplicating-writer.ts';
import { failureType } from './sql-server-failure-type.ts';
import { SqlServerFiles } from './sql-server-files.ts';
import { identifiers, quote } from './sql-server-identifiers.ts';
import { SqlServerLoad } from './sql-server-load.ts';
import { readNumbering, sqlServerDatabase } from './sql-server-numbering.ts';
import { SqlServerOverwriteDeduplicatingWriter } from './sql-server-overwrite-deduplicating-writer.ts';
import { SqlServerOverwriteWriter } from './sql-server-overwrite-writer.ts';
import { warehouse } from './sql-server-schemas.ts';
import { SqlServerTable } from './sql-server-table.ts';
import type { SqlServerWriter } from './sql-server-writer.ts';

// The key of a destination's database, for the views and computed datasets
// of this package, which live in it. The index does not export it, so only
// this package connects through a destination.
export const database = Symbol('database');

/**
 * The checkpoint tables that a destination opens in _warehouse: the schema and
 * the declaration of the SQL Server checkpoint store of @zukhruf/checkpoint
 * in it, with the ledger of @zukhruf/schema-drift there too. The host applies
 * it to the database before the first load, on sqlServerSession of its own
 * connection, with rows: 'keep', since a checkpoint is progress; a load and
 * checkpoints() only check it, and throw SchemaDriftError when a table is
 * missing or stale.
 */
export const checkpointTables = new SqlServerDeclaration(
  [
    `CREATE SCHEMA ${quote(warehouse)}`,
    ...SqlServerCheckpointStore.declaration(warehouse).statements,
  ],
  { ledgerSchema: warehouse },
);

// Loads into the database of a login: each target is a reader view in marts
// over a raw table in _warehouse, as in elt-postgresql (ADR 0001). The login
// carries credentials, so it stays private and out of location(), which is
// persisted with checkpoints.
// The copies' checkpoints live in _warehouse, on the load's one connection,
// so a stage commits its rows in the write of the checkpoint commit (ADR
// 0038).
export class SqlServerDestination extends Destination<
  SqlServerTable,
  SqlServerWrite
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
  readonly [database]: SqlServerDatabase;

  constructor({
    login,
    retention = Temporal.Duration.from({ days: 30 }),
  }: {
    login: SqlServerLogin;
    retention?: Temporal.Duration;
  }) {
    super();
    if (retention.sign < 0)
      throw new RangeError(`Retention ${retention} must not be negative`);
    this[database] = new SqlServerDatabase(login);
    this.retention = retention;
    Object.freeze(this);
  }

  // SQL Server compares names without case, so one raw table has one
  // location.
  override location(target: SqlServerTable): string {
    return identifiers.key(target.raw);
  }

  // One connection for the whole run; each commit is its own transaction,
  // numbered in the numbering that the destinations of the database share.
  override async load(owner: {
    clock: PipelineClock;
    connection: string;
  }): Promise<Load<SqlServerTable, SqlServerWrite>> {
    const load = await SqlServerLoad.open(
      this[database],
      { connector: owner.connection },
      { clock: owner.clock, retention: this.retention },
    );
    let checkpoints: SqlServerCheckpointStore;
    try {
      await makeSchema(load.connection, warehouse);
      checkpoints = await SqlServerCheckpointStore.open({
        session: checkpointSession(load.connection, (work) =>
          load.transaction(work),
        ),
        schema: warehouse,
      });
    } catch (error) {
      await load[Symbol.asyncDispose]();
      throw error;
    }
    return {
      checkpoints,
      prepare: (configuration, target, binding) =>
        this.createWriter(configuration, target).prepare(load, binding),
      [Symbol.asyncDispose]: () => load[Symbol.asyncDispose](),
    };
  }

  override async checkpoints({
    clock,
  }: {
    clock: PipelineClock;
  }): Promise<AsyncDisposable & { readonly store: SqlServerCheckpointStore }> {
    const connection = await connect(this[database], clock);
    try {
      await makeSchema(connection, warehouse);
      const store = await SqlServerCheckpointStore.open({
        session: sqlServerSession(connection),
        schema: warehouse,
      });
      return {
        store,
        [Symbol.asyncDispose]: () => connection[Symbol.asyncDispose](),
      };
    } catch (error) {
      await connection[Symbol.asyncDispose]();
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
    await using connection = await connect(this[database], globalThis);
    return positionsAfter(
      await readNumbering(connection),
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
    return readAsOf(this[database], position);
  }

  // A file storage in the database of this destination, which a copy gives
  // to .store() and a DocumentText reads.
  files(): FileStorage {
    return new SqlServerFiles(this[database]);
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
          this[database],
          table,
          this.retention,
        );
      case 'overwrite':
        return new SqlServerOverwriteWriter(
          configuration,
          this[database],
          table,
          this.retention,
        );
      case 'append_dedup':
        return new SqlServerDeduplicatingWriter(
          configuration,
          this[database],
          table,
          this.retention,
        );
      case 'overwrite_dedup':
        return new SqlServerOverwriteDeduplicatingWriter(
          configuration,
          this[database],
          table,
          this.retention,
        );
    }
  }
}

// Whether destination loads into the database of into: the same server, port
// and database, so the relations of the one are the relations of the other.
export function sameDatabase(
  destination: Destination<SqlServerTable>,
  into: SqlServerDestination,
): boolean {
  return (
    destination instanceof SqlServerDestination &&
    destination[database].location === into[database].location
  );
}

// One session of the database of destination, outside any transaction, with
// XACT_ABORT ON, for a derived dataset that another package declares, as
// openDestination of elt-sqlite opens the file of its destination. The owner
// disposes it.
export function connectDestination(
  destination: SqlServerDestination,
  clock: PipelineClock,
): Promise<SqlServerConnection> {
  return connect(destination[database], clock);
}
