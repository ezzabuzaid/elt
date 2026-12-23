import { type Gauge, Group } from '@zukhruf/async';
import {
  SqlServerAuthenticationFailedError,
  SqlServerConnectionClosedError,
  SqlServerPermissionDeniedError,
} from '@zukhruf/sql/sqlserver';

import {
  Catalog,
  type CopyConfiguration,
  type ExtractionCoverage,
  type FailureType,
  type Partition,
  type PartitionStates,
  type PipelineClock,
  Source,
  type SourceMessage,
  type Stream,
} from '@eltjs/elt';
import type {
  SqlServerDatabase,
  SqlServerSession,
  SqlServerTable,
} from '@eltjs/sdk-microsoft-sql-server';

import { ChangeTrackingStream } from './change-tracking-stream.ts';
import { FullRefreshStream } from './full-refresh-stream.ts';
import { RowversionStream } from './rowversion-stream.ts';
import { SnapshotStream } from './snapshot-stream.ts';
import type { SqlServerStream } from './sql-server-stream.ts';
import { WatchGauges } from './watch-gauges.ts';
import { WholeTableGauges } from './whole-table-gauges.ts';

// How often a watch asks the database whether anything changed, when the
// host does not say. Each check runs up to four queries, and three of them
// read the metadata of every table, so a watch finds a change within half a
// minute and leaves the server alone for the rest of it.
const defaultPollIntervalMs = 30_000;

// How long the queries of one check can take. Each query took 160 to 300 ms
// on Azure SQL Database, and a check runs at most four at once, one on each
// connection of the session. A check that takes 10 s is stuck: its gauges
// fail, as a system failure, and the next check reads them again. The limit
// does not depend on the poll interval: the watch waits the interval after a
// check ends, so two checks never overlap, also when the interval is shorter.
const checkTimeoutMs = 10_000;

// What the streams of one read share: its session, and the clock a read waits
// on (ADR 0019 of elt).
class OpenRead implements AsyncDisposable {
  readonly session: SqlServerSession;
  readonly clock: PipelineClock;

  constructor(session: SqlServerSession, clock: PipelineClock) {
    this.session = session;
    this.clock = clock;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.session[Symbol.asyncDispose]();
  }
}

// The gauges of one stream: a check wakes the stream when one changed. The
// streams of a watch share its session, which the first group that the
// pipeline disposes closes.
class StreamGroup extends Group implements AsyncDisposable {
  readonly #gauges: WatchGauges;

  constructor(members: readonly Gauge[], gauges: WatchGauges) {
    super(members);
    this.#gauges = gauges;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.#gauges[Symbol.asyncDispose]();
  }
}

// Change Tracking when the login can read it, else the rowversion, else a
// snapshot of the whole table, all by key; a table with no key in full.
function streamFor(
  table: SqlServerTable,
  whole: WholeTableGauges,
): SqlServerStream {
  if (table.primaryKey.length === 0) return new FullRefreshStream(table, whole);
  if (table.changeTracking === 'readable')
    return new ChangeTrackingStream(table);
  if (table.rowversion !== undefined) return new RowversionStream(table);
  return new SnapshotStream(table, whole);
}

// The address names one database and the server calls it another, letter
// case included: the identity, and so the id of each copy, comes from the
// address, so the source refuses to read until the address gives the name
// that DB_NAME() gives (ADR 0009).
export class SqlServerDatabaseNameError extends Error {
  override name = 'SqlServerDatabaseNameError';
  readonly addressed: string;
  readonly actual: string;

  constructor(addressed: string, actual: string) {
    super(
      `The address names the database ${addressed}, and the server calls it ${actual}: give the address the name that DB_NAME() gives, so each copy keeps its id`,
    );
    this.addressed = addressed;
    this.actual = actual;
  }
}

// What one discovery found: the streams of the tables, by name.
type Discovered = {
  readonly catalog: Catalog;
  readonly streams: ReadonlyMap<string, SqlServerStream>;
};

// Every table one SQL Server database holds that the login can read, one
// stream each, named <schema>.<table>. A source is built with no I/O; it
// describes the tables when the pipeline asks it to discover, at the start
// of each run and watch, so a table whose columns changed arrives as a
// changed stream, which starts its copy over (elt ADR 0048). Its identity is
// sql-server: and the name of the database that its address gives (ADR 0009).
export class SqlServerSource extends Source<OpenRead> {
  readonly identity: string;
  readonly #database: SqlServerDatabase;
  readonly #name: string;
  readonly #pollIntervalMs: number;
  // Nothing before the first discovery.
  #discovered: Discovered = { catalog: new Catalog([]), streams: new Map() };

  // pollIntervalMs is the time from the end of one check of a watch to the
  // start of the next, 30 s when the host does not give it.
  constructor(
    database: SqlServerDatabase,
    {
      pollIntervalMs = defaultPollIntervalMs,
    }: { readonly pollIntervalMs?: number } = {},
  ) {
    super();
    if (database.name === undefined)
      throw new TypeError(
        'A SqlServerSource requires an address that names its database, its identity',
      );
    if (!Number.isSafeInteger(pollIntervalMs) || pollIntervalMs < 1)
      throw new TypeError(
        'pollIntervalMs must be a whole number of milliseconds of at least one',
      );
    this.identity = `sql-server:${database.name}`;
    this.#database = database;
    this.#name = database.name;
    this.#pollIntervalMs = pollIntervalMs;
    Object.freeze(this);
  }

  protected get catalog(): Catalog {
    return this.#discovered.catalog;
  }

  // The tables of the database now, one stream each. signal stops every
  // query of the discovery (ADR 0006).
  override async discover({
    signal,
  }: {
    readonly signal: AbortSignal;
  }): Promise<Catalog> {
    await using session = await this.#database.open({ signal });
    if (session.name !== this.#name)
      throw new SqlServerDatabaseNameError(this.#name, session.name);
    // A table whose every column is denied has nothing to read.
    const tables = (await session.tables({ signal })).filter(
      ({ columns }) => columns.length > 0,
    );
    const whole = await WholeTableGauges.discover(session, { signal });
    const streams = tables.map((table) => streamFor(table, whole));
    this.#discovered = {
      catalog: new Catalog(streams.map(({ stream }) => stream)),
      streams: new Map(streams.map((stream) => [stream.stream.name, stream])),
    };
    return this.#discovered.catalog;
  }

  protected override async open(
    _streams: readonly Stream[],
    _signal: AbortSignal | undefined,
    _states: unknown,
    clock: PipelineClock,
  ): Promise<OpenRead> {
    return new OpenRead(await this.#database.open(), clock);
  }

  // A server that cannot be reached now is a system failure: a later
  // attempt, or the next check of a watch, can succeed.
  protected override readonly configErrors = [
    SqlServerAuthenticationFailedError,
    SqlServerPermissionDeniedError,
    SqlServerDatabaseNameError,
  ];

  // A session that the server or the network ended, a KILL included, is
  // transient, as elt-sqlserver types it (ADR 0043 of elt): run() tries the
  // read again on a new connection, as Debezium retries a communication
  // error, and that try meets the cause, such as a login the server now
  // refuses, which is config.
  override failureType(error: unknown): FailureType {
    return error instanceof SqlServerConnectionClosedError
      ? 'transient'
      : super.failureType(error);
  }

  coverage(stream: Stream): ExtractionCoverage {
    return this.#reader(stream).coverage();
  }

  async currentAsOf() {
    return null;
  }

  // Checks the gauges of the streams every poll interval. A refused login fails
  // every stream as config, and the pipeline reads its gauges no more in
  // this watch.
  override changeSignals(streams: readonly Stream[], clock: PipelineClock) {
    const gauges = new WatchGauges(this.#database, clock);
    return streams.map((stream) => ({
      gauge: new StreamGroup(this.#reader(stream).gauges(gauges), gauges),
      streams: [stream],
      interval: this.#pollIntervalMs,
      timeout: checkTimeoutMs,
    }));
  }

  protected override extract(
    configuration: CopyConfiguration,
    state: unknown,
    _partition: Partition | null,
    { session, clock }: OpenRead,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncIterable<SourceMessage> {
    return this.#reader(configuration.stream).extract(
      configuration,
      state,
      session,
      { clock, signal },
      states,
    );
  }

  #reader(stream: Stream): SqlServerStream {
    const reader = this.#discovered.streams.get(stream.name);
    if (reader === undefined)
      throw new TypeError(`SQL Server has no stream ${stream.name}`);
    return reader;
  }
}
