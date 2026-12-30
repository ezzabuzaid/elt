import { channel } from 'node:diagnostics_channel';

import type { Connection } from './connection.ts';
import type { Copy, CopyOutcome } from './copy.ts';
import type { FailureType } from './source.ts';
import type { Target as DestinationTarget } from './target.ts';
import type { Upstream } from './upstream.ts';
import type { WriteCount } from './writer.ts';

// What each pass publishes while it runs, on node:diagnostics_channel
// channels, as Node asks a module to publish what it does
// (doc/api/diagnostics_channel.md) and as Got and undici publish their
// requests. A subscriber gets each message as unknown and tells it by its
// class. A subscriber that throws never stops the pass: Node reports the error
// as an uncaught exception. Messages carry no scope: a host that runs several
// passes tells its own by running them in an AsyncLocalStorage, as Node calls
// a subscriber in the async context of the publisher. Each start is followed by
// exactly one end, a finish or an unrecorded, as Node's TracingChannel always
// produces an end for its start (ADR 0056). An upstream message is no end: it
// follows the end of a pass, or comes from a check of a watch, with no pass
// (ADR 0062). Neither is a refreshFailure: a refresh that a commit asked for
// can fail in the pass or after it.
export const passChannels = {
  start: channel('elt:pass.start'),
  progress: channel('elt:copy.progress'),
  finish: channel('elt:pass.finish'),
  unrecorded: channel('elt:pass.unrecorded'),
  failure: channel('elt:pass.failure'),
  upstream: channel('elt:stream.upstream'),
  refreshFailure: channel('elt:refresh.failure'),
};

/**
 * A pass began: its sync history recorded the attempt. When the history could
 * not, a PassUnrecorded whose end is unread follows at once.
 */
export class PassStarted {
  readonly connection: Connection<DestinationTarget>;
  constructor(connection: Connection<DestinationTarget>) {
    this.connection = connection;
  }
}

/**
 * One copy of a running pass so far, counted as Airbyte's sync stats tracker
 * counts a stream: what the source emitted and what the destination
 * committed. It ends once, complete or incomplete, as Airbyte's stream status
 * does.
 */
export class CopyProgress {
  readonly connection: Connection<DestinationTarget>;
  readonly copy: Copy<DestinationTarget>;
  readonly status: 'running' | 'complete' | 'incomplete';
  readonly emitted: WriteCount;
  readonly committed: WriteCount;
  constructor(
    connection: Connection<DestinationTarget>,
    copy: Copy<DestinationTarget>,
    status: 'running' | 'complete' | 'incomplete',
    emitted: WriteCount,
    committed: WriteCount,
  ) {
    this.connection = connection;
    this.copy = copy;
    this.status = status;
    this.emitted = emitted;
    this.committed = committed;
  }
}

/** A pass ended, once its sync history recorded each copy's outcome. */
export class PassFinished {
  readonly connection: Connection<DestinationTarget>;
  readonly outcomes: readonly CopyOutcome<DestinationTarget>[];
  constructor(
    connection: Connection<DestinationTarget>,
    outcomes: readonly CopyOutcome<DestinationTarget>[],
  ) {
    this.connection = connection;
    this.outcomes = outcomes;
  }
}

/**
 * How a pass ended that its sync history holds no end of. unread: the history
 * could not record the start, so the pass read nothing; error is the
 * history's. read: the pass ran, and each outcome is what its copy committed,
 * but the history could not record them; error is the history's. The
 * failureType is the history's too, and system when its failureType() throws.
 * broken: the pass threw error, so it has no outcomes; each copy still open
 * first published an incomplete CopyProgress.
 */
export type UnrecordedEnd =
  | {
      readonly kind: 'unread';
      readonly error: unknown;
      readonly failureType: FailureType;
    }
  | {
      readonly kind: 'read';
      readonly outcomes: readonly CopyOutcome<DestinationTarget>[];
      readonly error: unknown;
      readonly failureType: FailureType;
    }
  | { readonly kind: 'broken'; readonly error: unknown };

/** A pass ended, and its sync history holds no record of that end. */
export class PassUnrecorded {
  readonly connection: Connection<DestinationTarget>;
  readonly end: UnrecordedEnd;
  constructor(connection: Connection<DestinationTarget>, end: UnrecordedEnd) {
    this.connection = connection;
    this.end = end;
  }
}

/**
 * A connection produced no pass, such as an invalid connection or a failed
 * change signal, once its sync history recorded why.
 */
export class PassFailed {
  readonly connection: Connection<DestinationTarget>;
  readonly error: unknown;
  readonly failureType: FailureType;
  constructor(
    connection: Connection<DestinationTarget>,
    error: unknown,
    failureType: FailureType,
  ) {
    this.connection = connection;
    this.error = error;
    this.failureType = failureType;
  }
}

/**
 * A derived dataset started to fail, as the DatasetFailure of a watch: once for
 * each run of failures, and once more for a loss to another definition. error
 * is the dataset's own, and failureType is what the dataset says of it.
 */
export class RefreshFailed {
  readonly dataset: string;
  readonly error: unknown;
  readonly failureType: FailureType;
  constructor(dataset: string, error: unknown, failureType: FailureType) {
    this.dataset = dataset;
    this.error = error;
    this.failureType = failureType;
  }
}

/**
 * What the source answers of the upstream of some streams changed, once the
 * sync history recorded it with a pass or a check. upstreams holds only the
 * streams whose answer is not the last one that this pipeline recorded, by the
 * name of the stream; the first answer of a stream is a change.
 */
export class UpstreamChanged {
  readonly connection: Connection<DestinationTarget>;
  readonly upstreams: ReadonlyMap<string, Upstream>;
  constructor(
    connection: Connection<DestinationTarget>,
    upstreams: ReadonlyMap<string, Upstream>,
  ) {
    this.connection = connection;
    this.upstreams = upstreams;
  }
}
