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

// How often a watch asks the database whether anything changed.
const pollIntervalMs = 30_000;

// How long the queries of one check can take. Each query took 160 to 300 ms
// on Azure SQL Database, and a check runs at most four at once, one on each
// connection of the session. A check that takes a third of the interval is
// stuck: its gauges fail, as a system failure, and the next check reads them
// again.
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

// Every table one SQL Server database holds that the login can read, one
// stream each, named <schema>.<table>. The streams are the database's own
// tables, so a source is discovered, and a host discovers it again on every
// run: a table whose columns changed arrives as a changed stream, which
// starts its copy over.
export class SqlServerSource extends Source<OpenRead> {
  readonly identity: string;
  protected readonly catalog: Catalog;
  readonly #database: SqlServerDatabase;
  readonly #streams: ReadonlyMap<string, SqlServerStream>;

  static async discover(
    database: SqlServerDatabase,
    {
      schemas,
      signal,
    }: {
      readonly schemas?: readonly string[];
      readonly signal?: AbortSignal;
    } = {},
  ): Promise<SqlServerSource> {
    await using session = await database.open({ signal });
    // A table whose every column is denied has nothing to read.
    const tables = (await session.tables({ signal })).filter(
      ({ schema, columns }) =>
        columns.length > 0 &&
        (schemas === undefined || schemas.includes(schema)),
    );
    // A schema that keeps nothing is misspelled, cased unlike the database, or
    // not granted; loading less in silence would hide it.
    for (const schema of schemas ?? [])
      if (!tables.some((table) => table.schema === schema))
        throw new TypeError(
          `The schemas to keep name ${schema}, which holds no table this login can read in ${session.name}`,
        );
    const whole = await WholeTableGauges.discover(session, { signal });
    return new SqlServerSource(
      session.name,
      database,
      tables.map((table) => streamFor(table, whole)),
    );
  }

  private constructor(
    name: string,
    database: SqlServerDatabase,
    streams: readonly SqlServerStream[],
  ) {
    super();
    this.identity = `sql-server:${name}`;
    this.#database = database;
    this.#streams = new Map(
      streams.map((stream) => [stream.stream.name, stream]),
    );
    this.catalog = new Catalog(streams.map(({ stream }) => stream));
    Object.freeze(this);
  }

  // The streams the database's tables became, by name.
  get streams(): readonly Stream[] {
    return this.catalog.streams;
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

  // Checks the gauges of the streams every 30 s. A refused login fails
  // every stream as config, and the pipeline reads its gauges no more in
  // this watch.
  override changeSignals(streams: readonly Stream[], clock: PipelineClock) {
    const gauges = new WatchGauges(this.#database, clock);
    return streams.map((stream) => ({
      gauge: new StreamGroup(this.#reader(stream).gauges(gauges), gauges),
      streams: [stream],
      interval: pollIntervalMs,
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
    const reader = this.#streams.get(stream.name);
    if (reader === undefined)
      throw new TypeError(`SQL Server has no stream ${stream.name}`);
    return reader;
  }
}
