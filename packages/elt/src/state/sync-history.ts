import { inspect } from 'node:util';

import type { PipelineClock } from '../core/clock.ts';
import type { Connection } from '../core/connection.ts';
import { type Copy, type CopyOutcome, describeFailures } from '../core/copy.ts';
import type { ExtractionCoverage, FailureType } from '../core/source.ts';
import type { Target as DestinationTarget } from '../core/target.ts';
import type { Upstream } from '../core/upstream.ts';
import type { LoadFailure } from '../core/writer.ts';

export type SyncStatus = 'succeeded' | 'partial' | 'failed' | 'cancelled';

// A copy that a pass declares: with what a pass over its stream covers, or,
// for a copy whose stream the run never described, because the discovery of
// its source failed or the source has no stream of its name, with no
// coverage (ADR 0048).
export type DeclaredCopy<Target extends DestinationTarget> =
  | { readonly copy: Copy<Target>; readonly coverage: ExtractionCoverage }
  | { readonly copy: Copy<Target> };

// A stream that a check at that time found unchanged, and what its source
// answered of its upstream then.
export type StreamCheck = {
  readonly stream: string;
  readonly at: Date;
  readonly upstream: Upstream;
};

// One pass as recorded: declared before its read, closed with what it loaded.
// upstreams holds, by stream, what its source answered of its upstream before
// the pass; a stream it does not hold has a source that could not tell. at is
// when the pass ended, on the clock of its pipeline. The pipeline disposes it
// once the pass ended, with an outcome or not, so a history may hold what
// shows that the pass still runs, such as a database session.
export type RecordedPass<Target extends DestinationTarget> = AsyncDisposable & {
  finish(
    outcomes: readonly CopyOutcome<Target>[],
    upstreams: ReadonlyMap<string, Upstream>,
    at: Date,
  ): Promise<void>;
  // The pass produced no outcomes, so what it committed is unknown.
  fail(error: unknown, failureType: FailureType, at: Date): Promise<void>;
};

// The stop of what a history records, a pass or a watch, and the clock of its
// pipeline. The signal stops that work, and not the history, which then still
// records how it ended. But a history whose store can go silent waits for it
// only for a short time after the abort, on the clock, and then gives up what
// it was recording.
export type HistoryStop = {
  readonly signal: AbortSignal | undefined;
  readonly clock: PipelineClock;
};

// How often a history records the checks that found a connection's streams
// unchanged. A source checks about every second; a reader needs
// current_as_of only to about a minute, and every record is a write.
const checkRecordMs = 60_000;

// As Airbyte's platform keeps each connection's jobs and attempts apart from
// any connector, the orchestrator records every pass here. A pass is one
// connection's read over the copies it selected. A history reads no clock:
// the pipeline gives the time of each event it records, from its own clock.
export abstract class SyncHistory<Target extends DestinationTarget> {
  // When each connection's checks were last recorded.
  readonly #checkedAt = new Map<string, number>();

  // Refuses, without I/O, a connection this history cannot record.
  validate(_connection: Connection<Target>): void {}

  // Brings the history's storage to its declaration, and records the streams
  // that each connection copies now, before the pipeline records anything. As
  // Airbyte's destinations set up their tables before the first record, the
  // pipeline calls it before every run or watch, so it is safe to repeat. The
  // status regards only the recorded streams, and a connection that is not
  // given keeps its own, as another pipeline can load the same store
  // (ADR 0055). at is when the pipeline installs it.
  abstract install(
    connections: readonly Connection<Target>[],
    at: Date,
    stop: HistoryStop,
  ): Promise<void>;

  // Durable when it resolves, so a pass that never finishes stays visible as
  // unfinished rather than missing. at is when the pass starts. An attempt
  // that the history gave up after the stop stays unfinished as after a kill.
  abstract begin(
    connection: Connection<Target>,
    copies: readonly DeclaredCopy<Target>[],
    at: Date,
    stop: HistoryStop,
  ): Promise<RecordedPass<Target>>;

  // At that moment a watch's source checked its streams and found them
  // unchanged since their last copy loaded, so readers see them current as of
  // then though no pass read them, as a Debezium heartbeat moves a connector's
  // position with no change to carry. A connection's first check is recorded
  // at once, and the next at most once a minute; current gives the streams
  // to record only then, since asking a source can cost a process call.
  async checked(
    connection: Connection<Target>,
    at: Date,
    current: (at: Date) => Promise<readonly StreamCheck[]>,
    stop: HistoryStop,
  ): Promise<void> {
    const last = this.#checkedAt.get(connection.name);
    if (last !== undefined && at.getTime() - last < checkRecordMs) return;
    this.#checkedAt.set(connection.name, at.getTime());
    await this.recordChecks(connection, await current(at), stop);
  }

  // Durable when it resolves.
  protected abstract recordChecks(
    connection: Connection<Target>,
    checks: readonly StreamCheck[],
    stop: HistoryStop,
  ): Promise<void>;

  // What kind of failure an error that this history raised is: what its
  // install, begin, checked or a RecordedPass threw. Only the history knows
  // which errors of its store mean that a person must change the setup, as
  // a destination knows it for its load. A watch stops at a config failure,
  // and a system failure fails only the pass or the check that met it
  // (ADR 0042).
  abstract failureType(error: unknown): FailureType;
}

// A failure as a history records it in a copy's failures. stacktrace is the
// error as Node renders it, with its stack and every cause it chains, such as
// the code of a refused connection behind "fetch failed", as Airbyte keeps a
// FailureReason's stacktrace beside its message.
export function recordedFailure({
  partition,
  error,
  failureType,
}: LoadFailure) {
  return {
    partition,
    error: errorMessage(error),
    failure_type: failureType,
    stacktrace: inspect(error),
  };
}

// What a source answered of a stream's upstream, as a history records it, one
// row for each stream. A history keeps the later of the stored current_as_of
// and this one, so the time never goes back, and replaces the other fields: it
// keeps the last recorded answer. That is not the newest one only when two
// processes record one connection, and a pass that asked first ends last. A
// null current_as_of keeps the stored one.
export type RecordedUpstream = {
  readonly stream: string;
  readonly current_as_of: string | null;
  readonly upstream: Upstream['kind'];
  readonly writer_id: string | null;
  readonly writer_name: string | null;
};

export function checkedUpstream({
  stream,
  at,
  upstream,
}: StreamCheck): RecordedUpstream {
  return recordedUpstream(stream, upstream, at);
}

// What a pass that began at startedAt records of the upstreams: only a stream
// that loaded completely is current as of the pass. That its app is closed is
// also true of a stream that did not load.
export function passUpstreams(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
  upstreams: ReadonlyMap<string, Upstream>,
  startedAt: Date,
): RecordedUpstream[] {
  const loaded = new Set(
    outcomes
      .filter((outcome) => copyStatus(outcome) === 'succeeded')
      .map(({ copy }) => copy.from.name),
  );
  return [...upstreams].map(([stream, upstream]) =>
    recordedUpstream(stream, upstream, loaded.has(stream) ? startedAt : null),
  );
}

// readAt is when the stream matched its upstream, null when it did not. No
// time after it is recorded: a file dated in the future would hold the time
// for ever.
function recordedUpstream(
  stream: string,
  upstream: Upstream,
  readAt: Date | null,
): RecordedUpstream {
  const writer = upstream.kind === 'stopped' ? upstream.writer : null;
  const at =
    readAt === null || upstream.kind === 'live' || readAt < upstream.at
      ? readAt
      : upstream.at;
  return {
    stream,
    current_as_of: at?.toISOString() ?? null,
    upstream: upstream.kind,
    writer_id: writer?.id ?? null,
    writer_name: writer?.name ?? null,
  };
}

// The message of a thrown value, or the value as a string when it has none,
// since JavaScript can throw a value that is not an Error. The message alone
// tells, not Error.isError, which does not know a copy of an Error that a
// driver made with Object.create, as postgres.js copies the error of a lost
// connection.
export function errorMessage(error: unknown): string {
  return typeof error === 'object' &&
    error !== null &&
    'message' in error &&
    typeof error.message === 'string'
    ? error.message
    : String(error);
}

export function copyStatus({
  count,
  deleted,
  failures,
  cancelled,
}: CopyOutcome<DestinationTarget>): SyncStatus {
  if (cancelled) return 'cancelled';
  if (failures.length === 0) return 'succeeded';
  return count + deleted > 0 ? 'partial' : 'failed';
}

export function passStatus(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
): SyncStatus {
  if (outcomes.some(({ cancelled }) => cancelled)) return 'cancelled';
  if (outcomes.every(({ failures }) => failures.length === 0))
    return 'succeeded';
  return outcomes.some((outcome) => copyStatus(outcome) !== 'failed')
    ? 'partial'
    : 'failed';
}

// Whose a pass's failures are to fix: config when any one is the user's, else
// system when any one is not transient, else transient, which heals by
// itself; null when nothing failed or the run was stopped on request.
export function passFailureType(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
): FailureType | null {
  const status = passStatus(outcomes);
  if (status === 'succeeded' || status === 'cancelled') return null;
  const types = new Set(
    outcomes.flatMap(({ failures }) =>
      failures.map(({ failureType }) => failureType),
    ),
  );
  if (types.has('config')) return 'config';
  return types.has('system') ? 'system' : 'transient';
}

// What did not load in a pass, or null when every copy loaded completely.
export function passError(
  outcomes: readonly CopyOutcome<DestinationTarget>[],
): string | null {
  return outcomes.some(({ failures }) => failures.length > 0)
    ? describeFailures(outcomes)
    : null;
}
