import type { DatabaseSync } from 'node:sqlite';

import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import {
  type Connection,
  type CopyOutcome,
  type DeclaredCopy,
  type FailureType,
  type RecordedPass,
  type StreamCheck,
  SyncHistory,
  copyStatus,
  errorMessage,
  passError,
  passFailureType,
  passStatus,
  recordedFailure,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { describeViews } from './sqlite-descriptions.ts';
import { SQLiteDestination } from './sqlite-destination.ts';
import { failureType } from './sqlite-failure-type.ts';
import type { SQLiteTable } from './sqlite-table.ts';
import {
  attempts,
  catalogView,
  checks,
  connectionStreams,
  coverage,
  syncHistoryViews,
  warehouse,
} from './sqlite-warehouse.ts';

// Records every pass in the file its connection loads, beside the data, and
// shows readers that history, and the catalog, through views there.
export class SQLiteSyncHistory extends SyncHistory<SQLiteTable> {
  readonly #soleWriter: boolean;

  // soleWriter: the caller knows that no other process runs a pass of its
  // connections while this history is in use, such as the leader of a
  // connection's flight.
  constructor(options?: { readonly soleWriter?: boolean }) {
    super();
    this.#soleWriter = options?.soleWriter === true;
    Object.freeze(this);
  }

  override validate(connection: Connection<SQLiteTable>): void {
    this.#path(connection);
  }

  // What the destination calls config, and SQLite's ERROR (1), such as a
  // table or a column of the history that is not there: the history runs
  // only its own statements on the tables it declares, so only its next
  // install brings them back. Every other error is what the destination
  // calls it, such as transient for a file that stays locked.
  override failureType(error: unknown): FailureType {
    return Error.isError(error) && 'errcode' in error && error.errcode === 1
      ? 'config'
      : failureType(error);
  }

  protected override async recordChecks(
    connection: Connection<SQLiteTable>,
    streamChecks: readonly StreamCheck[],
  ): Promise<void> {
    write(this.#path(connection), (database) => {
      const check = database.prepare(
        `INSERT INTO ${checks} ("connector", "stream", "checked_at") VALUES (?, ?, ?) ON CONFLICT DO UPDATE SET "checked_at" = excluded."checked_at"`,
      );
      for (const { stream, at } of streamChecks)
        check.run(connection.name, stream, at.toISOString());
    });
  }

  // Every selected stream is declared before reading, even if it produces no
  // rows or the process dies: an unfinished attempt stays running, never success.
  override async begin(
    connection: Connection<SQLiteTable>,
    copies: readonly DeclaredCopy<SQLiteTable>[],
    at: Date,
  ): Promise<RecordedPass<SQLiteTable>> {
    const path = this.#path(connection);
    const id = write(path, (database) => {
      const attempt = database
        .prepare(
          `INSERT INTO ${attempts} ("connector", "source", "started_at") VALUES (?, ?, ?) RETURNING "id"`,
        )
        .get(connection.name, connection.source.identity, at.toISOString());
      if (attempt === undefined)
        throw new Error('Sync attempt was not recorded');
      const id = Number(attempt.id);
      const declare = database.prepare(
        `INSERT INTO ${coverage} ("attempt_id", "stream", "target_table", "sync_mode", "destination_sync_mode", "description", "selection") VALUES (?, ?, ?, ?, ?, ?, ?)`,
      );
      // A copy whose stream the run never described has no coverage.
      for (const declared of copies)
        declare.run(
          id,
          declared.copy.from.name,
          declared.copy.to.name,
          declared.copy.modes.syncMode,
          declared.copy.modes.destinationSyncMode,
          'coverage' in declared ? declared.coverage.description : null,
          'coverage' in declared
            ? JSON.stringify(declared.coverage.selection)
            : null,
        );
      return id;
    });
    return {
      finish: async (outcomes, upstream, ended) =>
        this.#finish(path, id, outcomes, upstream, ended),
      fail: async (error, failureType, ended) =>
        write(path, (database) =>
          fail(database, id, error, failureType, ended),
        ),
      // Each write opens the file and closes it, so a pass holds nothing.
      [Symbol.asyncDispose]: async () => {},
    };
  }

  // Checks the warehouse declaration in each connection's file, which the
  // host applied with the history's tables and views and the catalog, and
  // throws SchemaDriftError when an object is missing or stale; then
  // describes the views of the history and the catalog there, and records the
  // streams that each connection copies in place of those it copied before,
  // which the status views regard. A sole writer
  // then records every pass of its connections that began and never
  // ended as failed: the process running it ended first, so no outcome will
  // come, as Airbyte fails a connection's unfinished jobs before it starts the
  // next. Any other caller leaves them running, since another process may
  // still be running them.
  override async install(
    connections: readonly Connection<SQLiteTable>[],
    at: Date,
  ): Promise<void> {
    const files = Map.groupBy(connections, (each) => this.#path(each));
    for (const [path, copying] of files)
      write(path, (database) => {
        warehouse.check(database);
        describeViews(database, [...syncHistoryViews, catalogView]);
        recordStreams(database, copying);
      });
    if (this.#soleWriter)
      for (const connection of connections)
        this.#failUnfinished(connection, at);
  }

  #failUnfinished(connection: Connection<SQLiteTable>, at: Date): void {
    const error = new Error(
      'The process running this pass ended before the pass did',
    );
    write(this.#path(connection), (database) => {
      const unfinished = database
        .prepare(
          `SELECT "id" FROM ${attempts} WHERE "connector" = ? AND "status" = 'running'`,
        )
        .all(connection.name);
      for (const { id } of unfinished)
        fail(database, Number(id), error, 'system', at);
    });
  }

  #path({ name, destination }: Connection<SQLiteTable>): string {
    if (!(destination instanceof SQLiteDestination))
      throw new TypeError(
        `Connection ${name}: SQLite sync history records SQLite destinations only`,
      );
    return persistent(destination);
  }

  #finish(
    path: string,
    id: number,
    outcomes: readonly CopyOutcome<SQLiteTable>[],
    upstream: ReadonlyMap<string, Date>,
    ended: Date,
  ): void {
    write(path, (database) => {
      const record = database.prepare(
        `UPDATE ${coverage} SET "status" = ?, "written_count" = ?, "deleted_count" = ?, "failures" = ? WHERE "attempt_id" = ? AND "stream" = ?`,
      );
      for (const outcome of outcomes)
        record.run(
          copyStatus(outcome),
          outcome.count,
          outcome.deleted,
          JSON.stringify(outcome.failures.map(recordedFailure)),
          id,
          outcome.copy.from.name,
        );
      const bound = database.prepare(
        `UPDATE ${coverage} SET "upstream_current_as_of" = ? WHERE "attempt_id" = ? AND "stream" = ?`,
      );
      for (const [stream, at] of upstream)
        bound.run(at.toISOString(), id, stream);
      database
        .prepare(
          `UPDATE ${attempts} SET "completed_at" = ?, "status" = ?, "error" = ?, "failure_type" = ? WHERE "id" = ?`,
        )
        .run(
          ended.toISOString(),
          passStatus(outcomes),
          passError(outcomes),
          passFailureType(outcomes),
          id,
        );
    });
  }
}

function recordStreams(
  database: DatabaseSync,
  connections: readonly Connection<SQLiteTable>[],
): void {
  const record = database.prepare(
    `INSERT INTO ${connectionStreams} ("connector", "streams") VALUES (?, ?) ON CONFLICT DO UPDATE SET "streams" = excluded."streams"`,
  );
  for (const { name, streams } of connections)
    record.run(name, JSON.stringify(streams));
}

// A pass that produced no outcomes, so what it committed is unknown.
function fail(
  database: DatabaseSync,
  id: number,
  error: unknown,
  failureType: FailureType,
  at: Date,
): void {
  database
    .prepare(
      `UPDATE ${coverage} SET "status" = 'failed', "failures" = ? WHERE "attempt_id" = ?`,
    )
    .run(
      JSON.stringify([
        recordedFailure({ partition: null, error, failureType }),
      ]),
      id,
    );
  database
    .prepare(
      `UPDATE ${attempts} SET "status" = 'failed', "completed_at" = ?, "error" = ?, "failure_type" = ? WHERE "id" = ?`,
    )
    .run(at.toISOString(), errorMessage(error), failureType, id);
}

function persistent({ path }: SQLiteDestination): string {
  if (path === ':memory:')
    throw new TypeError('SQLite sync history requires a destination file');
  return path;
}

function write<T>(
  path: string,
  work: (database: DatabaseSync) => T extends PromiseLike<unknown> ? never : T,
): T {
  using database = open(path, { timeout: busyTimeout });
  return transaction(database, () => work(database), { mode: 'immediate' });
}
