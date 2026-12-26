import type { FailureType } from '../core/source.ts';
import type { UpstreamWriter } from '../core/upstream.ts';
import type { SyncStatus } from './sync-history.ts';

// running: begun and not yet ended, or left so by a process that stopped
// during it.
export type PassState = SyncStatus | 'running';

// currentAsOf is when everything the connector loaded last matched its
// upstream, as sync_status.current_as_of says.
type Started = {
  readonly startedAt: string;
  readonly lastSucceededAt: string | null;
  readonly currentAsOf: string | null;
};

// Only a pass that ended has completedAt, only one that did not load
// completely has an error, and only one whose copies failed says whose the
// failure is to fix.
export type PassStatus =
  | (Started & {
      readonly state: 'running';
      readonly completedAt: null;
      readonly error: null;
      readonly failureType: null;
    })
  | (Started & {
      readonly state: 'succeeded';
      readonly completedAt: string;
      readonly error: null;
      readonly failureType: null;
    })
  | (Started & {
      readonly state: 'cancelled';
      readonly completedAt: string;
      readonly error: string;
      readonly failureType: null;
    })
  | (Started & {
      readonly state: 'partial' | 'failed';
      readonly completedAt: string;
      readonly error: string;
      readonly failureType: FailureType;
    });

// How current a stream is, and what its source last answered of its upstream.
// A live one has a time too: with no watch, it was live only as of the last
// check or pass.
export type Currency =
  | { readonly kind: 'live' | 'periodic'; readonly asOf: string }
  | {
      readonly kind: 'stopped';
      readonly asOf: string;
      readonly writer: UpstreamWriter;
    };

// Only a stream whose copies failed in its latest attempt has an error.
// lastCompletedAt is when its newest ended attempt ended, however it ended;
// null when none ended, as while the stream runs its first attempt. currency
// is null until the stream loaded once.
export type StreamPassStatus = {
  readonly connection: string;
  readonly stream: string;
  readonly lastCompletedAt: string | null;
  readonly lastSucceededAt: string | null;
  readonly currency: Currency | null;
} & (
  | {
      readonly state: 'running' | 'succeeded' | 'cancelled';
      readonly error: null;
    }
  | { readonly state: 'partial' | 'failed'; readonly error: string }
);

type Ended = Exclude<PassStatus, { readonly state: 'running' }>;

// The latest passes of the connections of one destination as one pass, which
// is only as good as its worst connection: it runs while any of them runs,
// began when the first began, ended when the last ended, and is current only
// as of the least current. A failure of one connection makes the pass
// partial, not succeeded, and its error keeps the error of each connection
// that did not succeed, as Go's errors.Join does, one on each line.
export function combinedPass(
  passes: readonly [PassStatus, ...PassStatus[]],
): PassStatus {
  const started = {
    startedAt: earliest(passes.map(({ startedAt }) => startedAt)),
    lastSucceededAt: earliestOfAll(
      passes.map(({ lastSucceededAt }) => lastSucceededAt),
    ),
    currentAsOf: earliestOfAll(passes.map(({ currentAsOf }) => currentAsOf)),
  };
  const ended = passes.filter(
    (pass): pass is Ended => pass.state !== 'running',
  );
  if (ended.length < passes.length)
    return {
      ...started,
      state: 'running',
      completedAt: null,
      error: null,
      failureType: null,
    };
  const completedAt = latest(ended.map(({ completedAt }) => completedAt));
  const error = ended
    .flatMap((pass) => (pass.error === null ? [] : [pass.error]))
    .join('\n');
  if (ended.some(({ state }) => state === 'cancelled'))
    return {
      ...started,
      state: 'cancelled',
      completedAt,
      error,
      failureType: null,
    };
  if (ended.every(({ state }) => state === 'succeeded'))
    return {
      ...started,
      state: 'succeeded',
      completedAt,
      error: null,
      failureType: null,
    };
  return {
    ...started,
    state: ended.every(({ state }) => state === 'failed')
      ? 'failed'
      : 'partial',
    completedAt,
    error,
    failureType: mostDemandingFailureType(ended),
  };
}

// The type that asks the most of a person: config, then system, then
// transient, which heals by itself.
function mostDemandingFailureType(
  passes: readonly { readonly failureType: FailureType | null }[],
): FailureType {
  const types = new Set(passes.map(({ failureType }) => failureType));
  if (types.has('config')) return 'config';
  if (types.has('system')) return 'system';
  return 'transient';
}

function earliest(instants: readonly string[]): string {
  return instants.reduce((first, next) =>
    Date.parse(next) < Date.parse(first) ? next : first,
  );
}

function latest(instants: readonly string[]): string {
  return instants.reduce((last, next) =>
    Date.parse(next) > Date.parse(last) ? next : last,
  );
}

// The earliest instant, or null when any of them is null.
function earliestOfAll(instants: readonly (string | null)[]): string | null {
  const known = instants.filter((instant) => instant !== null);
  return known.length < instants.length ? null : earliest(known);
}

// A row of the sync_status view of a destination, with each time as ISO
// text.
export type SyncStatusRow = {
  readonly status: unknown;
  readonly startedAt: string;
  readonly completedAt: string | null;
  readonly error: unknown;
  readonly failureType: unknown;
  readonly lastSucceededAt: string | null;
  readonly currentAsOf: string | null;
};

// A row of the stream_status view, with each time as ISO text, and the
// errors of the stream's failures in its latest attempt.
export type StreamStatusRow = {
  readonly connection: unknown;
  readonly stream: unknown;
  readonly status: unknown;
  readonly error: unknown;
  readonly lastCompletedAt: string | null;
  readonly lastSucceededAt: string | null;
  readonly currentAsOf: string | null;
  readonly upstream: unknown;
  readonly writerId: unknown;
  readonly writerName: unknown;
};

// A sync_status row as the pass it records: the history completes every pass
// that ended, and gives an error to each that did not load completely.
export function recordedPassStatus(row: SyncStatusRow): PassStatus {
  const started = {
    startedAt: row.startedAt,
    lastSucceededAt: row.lastSucceededAt,
    currentAsOf: row.currentAsOf,
  };
  const state = passState(row.status);
  if (state === 'running')
    return {
      ...started,
      state,
      completedAt: null,
      error: null,
      failureType: null,
    };
  if (row.completedAt === null)
    throw new TypeError(`A sync history view gave a ${state} pass no end`);
  const ended = { ...started, completedAt: row.completedAt };
  switch (state) {
    case 'succeeded':
      return { ...ended, state, error: null, failureType: null };
    case 'cancelled':
      return { ...ended, state, error: String(row.error), failureType: null };
    default:
      return {
        ...ended,
        state,
        error: String(row.error),
        failureType: failureType(row.failureType),
      };
  }
}

// A stream_status row as the stream's latest outcome: only a copy that
// failed has an error.
export function recordedStreamStatus(row: StreamStatusRow): StreamPassStatus {
  const outcome = {
    connection: String(row.connection),
    stream: String(row.stream),
    lastCompletedAt: row.lastCompletedAt,
    lastSucceededAt: row.lastSucceededAt,
    currency: currency(row),
  };
  const state = passState(row.status);
  switch (state) {
    case 'partial':
    case 'failed':
      return { ...outcome, state, error: String(row.error) };
    default:
      return { ...outcome, state, error: null };
  }
}

function currency({
  currentAsOf: asOf,
  upstream,
  writerId,
  writerName,
}: StreamStatusRow): Currency | null {
  if (asOf === null) return null;
  switch (upstream) {
    case 'live':
    case 'periodic':
      return { kind: upstream, asOf };
    case 'stopped':
      return {
        kind: upstream,
        asOf,
        writer: { id: String(writerId), name: String(writerName) },
      };
    default:
      throw new TypeError(`Unknown upstream ${String(upstream)}`);
  }
}

function failureType(value: unknown): FailureType {
  switch (value) {
    case 'config':
    case 'system':
    case 'transient':
      return value;
    default:
      throw new TypeError(`Unknown failure type ${String(value)}`);
  }
}

function passState(value: unknown): PassState {
  switch (value) {
    case 'running':
    case 'succeeded':
    case 'partial':
    case 'failed':
    case 'cancelled':
      return value;
    default:
      throw new TypeError(`Unknown pass status ${String(value)}`);
  }
}
