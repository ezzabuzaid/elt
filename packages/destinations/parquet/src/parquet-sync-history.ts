import { randomUUID } from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';

import { SQLITE_ERROR, sqliteResultCode } from '@zukhruf/sqlite-open';

import {
  type Connection,
  type CopyOutcome,
  type DeclaredCopy,
  type FailureType,
  type RecordedPass,
  type RecordedUpstream,
  type StreamCheck,
  SyncHistory,
  checkedUpstream,
  copyStatus,
  errorMessage,
  passError,
  passFailureType,
  passStatus,
  passUpstreams,
  recordedFailure,
} from '@eltjs/elt';

import { failureType } from './failure-type.ts';
import type { LakeFolder } from './lake-folder.ts';
import { LakeState } from './lake-state.ts';
import { lakes } from './parquet-destination.ts';
import type { ParquetTable } from './parquet-table.ts';
import {
  attempts,
  connectionStreams,
  coverage,
  provisionSyncHistory,
  recordUpstream,
} from './sync-history-schema.ts';

// elt gives a history the time of each event and no clock. The waits of the
// passes are for another process, for at most a second, so they are in real
// time.
const clock = globalThis;

// Records every pass in the state file of the lake folder that its connection
// loads, and shows readers that history through views there (ADR 0003). Copied
// from packages/destinations/sqlite/src/sqlite-sync-history.ts, the first copy:
// mirror every fix in both files, and name both in the commit, until a third
// sync history in a SQLite file extracts it. docs/copied-from-elt-sqlite.md has
// the differences.
export class ParquetSyncHistory extends SyncHistory<ParquetTable> {
  override validate(connection: Connection<ParquetTable>): void {
    lakeOfConnection(connection);
  }

  // What the destination calls config, and SQLite's ERROR (1), such as a
  // table or a column of the history that is not there: the history runs
  // only its own statements on the tables it declares, so only its next
  // install brings them back. Every other error is what the destination
  // calls it, such as transient for a state file that stays locked.
  override failureType(error: unknown): FailureType {
    return sqliteResultCode(error)?.extendedCode === SQLITE_ERROR
      ? 'config'
      : failureType(error);
  }

  protected override async recordChecks(
    connection: Connection<ParquetTable>,
    streamChecks: readonly StreamCheck[],
  ): Promise<void> {
    write(lakeOfConnection(connection), (database) => {
      const record = database.prepare(recordUpstream);
      for (const check of streamChecks)
        record.run({ connector: connection.name, ...checkedUpstream(check) });
    });
  }

  // Every selected stream is declared before reading, even if it produces no
  // rows or the process dies: an unfinished attempt stays running, never
  // success. The presence of the pass is held before its attempt is recorded,
  // so no install and no other begin sees the attempt without it. An earlier
  // pass of the connection that ended with no outcome, such as one whose
  // finish failed under a watch, is recorded as failed here too: a watch
  // installs only once.
  override async begin(
    connection: Connection<ParquetTable>,
    copies: readonly DeclaredCopy<ParquetTable>[],
    at: Date,
  ): Promise<RecordedPass<ParquetTable>> {
    const lake = lakeOfConnection(connection);
    await using opened = new AsyncDisposableStack();
    const pass = randomUUID();
    opened.use(await lake.passes.join(pass, { clock }));
    const id = write(lake, (database) => {
      failEnded(database, lake, connection.name, at);
      const attempt = database
        .prepare(
          `INSERT INTO ${attempts} ("presence", "connector", "source", "started_at") VALUES (?, ?, ?, ?) RETURNING "id"`,
        )
        .get(
          pass,
          connection.name,
          connection.source.identity,
          at.toISOString(),
        );
      if (attempt === undefined)
        throw new Error('Sync attempt was not recorded');
      const id = Number(attempt.id);
      const declare = database.prepare(
        `INSERT INTO ${coverage} ("attempt_id", "stream", "target", "target_table", "sync_mode", "destination_sync_mode", "description", "selection") VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      );
      // A copy whose stream the run never described has no coverage.
      for (const declared of copies)
        declare.run(
          id,
          declared.copy.from.name,
          declared.copy.to.location,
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
    const held = opened.move();
    return {
      finish: async (outcomes, upstreams, ended) =>
        write(lake, (database) =>
          finish(database, id, outcomes, ended, {
            connector: connection.name,
            upstreams: passUpstreams(outcomes, upstreams, at),
          }),
        ),
      fail: async (error, failureType, ended) =>
        write(lake, (database) =>
          fail(database, id, error, failureType, ended),
        ),
      [Symbol.asyncDispose]: () => held.disposeAsync(),
    };
  }

  // Makes the tables and the views of the history in the state file of each
  // connection, and records the streams that the connection copies in place of
  // those it copied before, which the status views regard. Then it records as
  // failed every pass of the connections that began and never ended, and whose
  // process no longer holds its presence: no outcome will come, as Airbyte
  // fails a connection's unfinished jobs before it starts the next. A pass
  // that another process still runs stays running.
  override async install(
    connections: readonly Connection<ParquetTable>[],
    at: Date,
  ): Promise<void> {
    for (const connection of connections) {
      const lake = lakeOfConnection(connection);
      {
        using state = new LakeState(lake);
        provisionSyncHistory(state.database);
      }
      write(lake, (database) => {
        database
          .prepare(
            `INSERT INTO ${connectionStreams} ("connector", "streams") VALUES (?, ?) ON CONFLICT DO UPDATE SET "streams" = excluded."streams"`,
          )
          .run(connection.name, JSON.stringify(connection.streams));
        failEnded(database, lake, connection.name, at);
      });
      await lake.passes.sweep({ clock });
    }
  }
}

function lakeOfConnection({
  name,
  destination,
}: Connection<ParquetTable>): LakeFolder {
  const lake = lakes.get(destination);
  if (lake === undefined)
    throw new TypeError(
      `Connection ${name}: Parquet sync history records Parquet destinations only`,
    );
  return lake;
}

// A pass records its outcome before it gives up its presence, and this runs in
// a transaction that keeps every such record out. So a running attempt whose
// presence is not held, or is gone, gets no outcome.
function failEnded(
  database: DatabaseSync,
  lake: LakeFolder,
  connector: string,
  at: Date,
): void {
  const error = new Error(
    'The process running this pass ended before the pass did',
  );
  const running = database
    .prepare(
      `SELECT "id", "presence" FROM ${attempts} WHERE "connector" = ? AND "status" = 'running'`,
    )
    .all(connector);
  for (const { id, presence } of running)
    if (!lake.passes.has(String(presence)))
      fail(database, Number(id), error, 'system', at);
}

function finish(
  database: DatabaseSync,
  id: number,
  outcomes: readonly CopyOutcome<ParquetTable>[],
  ended: Date,
  {
    connector,
    upstreams,
  }: {
    readonly connector: string;
    readonly upstreams: readonly RecordedUpstream[];
  },
): void {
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
  const answer = database.prepare(recordUpstream);
  for (const upstream of upstreams) answer.run({ connector, ...upstream });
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

// Each write opens the state file and closes it.
function write<T>(
  lake: LakeFolder,
  work: (database: DatabaseSync) => T extends PromiseLike<unknown> ? never : T,
): T {
  using state = new LakeState(lake);
  return state.database.transaction(({ connection }) => work(connection));
}
