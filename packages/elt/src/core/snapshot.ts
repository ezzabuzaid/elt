import { setImmediate } from 'node:timers/promises';

import type { Format, Json } from '@zukhruf/checkpoint';
import {
  ClosedWorld,
  DeletionPolicy,
  type FailedGroup,
  type GroupedSnapshotIndex,
  type KeptGroup,
  type KeyedChanges,
  type SnapshotChange,
  SnapshotDifferential,
  type SnapshotGroup,
  type SnapshotIndex,
  type Verdict,
} from '@zukhruf/snapshot-differential';
import {
  SqliteGroupedSnapshotIndex,
  SqliteSnapshotIndex,
} from '@zukhruf/snapshot-differential/sqlite';

import type { CopyConfiguration } from './copy-configuration.ts';
import { Deduplication } from './deduplication.ts';
import { lossless, wellFormed } from './lossless-json.ts';
import { ClaimedStates } from './snapshot-indexes.ts';
import type {
  PartitionStates,
  StateMessage,
  UnversionedDelete,
} from './source.ts';
import type { Stream } from './stream.ts';

// A group the source lists without reading, because it knows the group did
// not change; and one it could not read, which keeps what the snapshot has.
export type { FailedGroup, KeptGroup };

export type SnapshotDiffOptions = {
  // What a vanished key means. A stream that emits deletions names one, such
  // as Retention for an upstream that drops records past an age, or Coverage
  // for a cache, or ClosedWorld for a scan that spans several reads or
  // rereads only a window. A stream that declares listsEveryRow diffs with
  // ClosedWorld and a stream that emits no deletions forgets, so neither
  // takes one.
  readonly policy?: DeletionPolicy;
  // This call lists one part of a scan that later calls go on with: it
  // deletes nothing, and the part that ends the scan deletes every key that
  // no part listed, for an upstream too large to list in one run. A call
  // that leaves it out lists a whole scan.
  readonly continues?: boolean;
  // The state of the source, for a source that keeps its own beside the
  // snapshot, such as the day its next read starts from: from is the state
  // that the last STATE committed, and to is the state after this call. A
  // STATE before the end of the diff commits only a part of its records, so
  // it carries from, and only the STATE that ends the diff carries to (ADR
  // 0045). The STATEs of a call that leaves it out carry null.
  readonly state?: { readonly from: unknown; readonly to: unknown };
  // The run's signal, as the extract receives it. A diff that finds nothing
  // changed yields no message for the run to stop at, so it stops itself at
  // the next record or group once the run is cancelled.
  readonly signal: AbortSignal | undefined;
};

type RowMessage<Data> =
  { readonly stream: string; readonly data: Data } | UnversionedDelete;

type SnapshotMessage<Data> = RowMessage<Data> | StateMessage;

// Reads for a source without a change feed. An incremental copy compares one
// complete scan with the previous snapshot, emits new or changed records, a
// DELETE for every vanished key the policy judges deleted, then a STATE; a
// scan of more than stateEvery new or changed records also commits a STATE
// after every stateEvery of them (ADR 0045). The snapshot is in the map
// states of the extract, one value for each key, and each STATE commits only
// the keys that changed, so a checkpoint's position stays small however large
// the snapshot is (ADR 0038). A full refresh replaces its target, so it emits
// every record of the scan, one at a time as the scan yields it, and saves
// nothing. rereads names the lookback window of a scan the next one repeats
// only in part; continues makes the call one part of a scan.
export function diffSnapshot<Data extends Record<string, unknown>>(
  configuration: CopyConfiguration,
  records: AsyncIterable<Data> | Iterable<Data>,
  states: PartitionStates,
  options: SnapshotDiffOptions & {
    readonly rereads?: (record: Data) => boolean;
  },
): AsyncGenerator<SnapshotMessage<Data>> {
  return diffVersionedSnapshot(configuration, records, states, options);
}

// diffSnapshot that compares each record by what fingerprint gives for it,
// such as the host's version of the row, in place of the hash of its
// content. A record whose fingerprint did not change keeps its row, also
// when its content changed.
export async function* diffVersionedSnapshot<
  Data extends Record<string, unknown>,
>(
  { stream, syncMode }: CopyConfiguration,
  records: AsyncIterable<Data> | Iterable<Data>,
  states: PartitionStates,
  options: SnapshotDiffOptions & {
    readonly rereads?: (record: Data) => boolean;
    readonly fingerprint?: ((record: Data) => string) | undefined;
  },
): AsyncGenerator<SnapshotMessage<Data>> {
  const deduplication = deduplicationOf(stream);
  if (stream.listsEveryRow && options.rereads !== undefined)
    throw new TypeError(
      `Stream ${stream.name} declares listsEveryRow, so each scan lists every row and rereads no window`,
    );
  const differential = differentialOf<Data>(
    deduplication,
    policyOf(stream, options.policy),
    options.fingerprint,
  );
  if (syncMode !== 'incremental') {
    for await (const data of records) yield { stream: stream.name, data };
    return;
  }
  // The snapshot is in a SQLite index on disk while the pass diffs, so the
  // heap of a pass does not grow with the keys of the stream (ADR 0045). The
  // claim of a pipeline's pass holds it, and its next pass diffs against it
  // with no read of the store while it equals the stored snapshot (ADR
  // 0049); a read outside a pipeline fills its own.
  await using owned = new AsyncDisposableStack();
  const index =
    states instanceof ClaimedStates
      ? await states.snapshotIndex(() => filledIndex(states))
      : owned.use(await filledIndex(states));
  const { continues, state = { from: null, to: null } } = options;
  for await (const change of differential.diff(
    untilStopped(records, options.signal),
    index,
    {
      ...options,
      ...(continues === undefined ? { stateEvery } : { continues }),
    },
  )) {
    if (!('state' in change)) {
      yield messageOf(deduplication, change);
      continue;
    }
    if (states instanceof ClaimedStates) states.advanced();
    writeChanges(states, snapshotStates.snapshot, change.state.snapshot);
    writeListed(states, snapshotStates.listed, change.state.listed);
    // Only the finish ends the diff, so only it carries the state after it.
    yield {
      type: 'STATE',
      stream: stream.name,
      state: change.type === 'finish' ? state.to : state.from,
    };
  }
}

// A SQLite index of the snapshot in the map states of states. A failed fill
// disposes of it.
async function filledIndex(states: PartitionStates): Promise<SnapshotIndex> {
  await using stack = new AsyncDisposableStack();
  const index = stack.use(new SqliteSnapshotIndex());
  await index.fill({
    snapshot: states.state(snapshotStates.snapshot, snapshotValue).entries(),
    listed: states.state(snapshotStates.listed, snapshotValue).entries(),
  });
  stack.move();
  return index;
}

// The most new or changed records that one STATE of a whole scan commits. The
// changes of a STATE wait in the heap until it commits, and the checkpoint
// store writes them in one transaction, so a first load in one STATE holds
// the whole stream (ADR 0045). A grouped scan commits after the group that
// brings its changes to stateEvery, so a group of more records commits them
// all in one STATE. A part of a scan in parts takes none: its source already
// bounds it, such as by a page of its upstream, and it ends with a STATE of
// its own, so its changes never come near stateEvery.
const stateEvery = 10_000;

// The map states that keep a snapshot of diffSnapshot: what the last scan
// saw of each key, and, while a scan in parts is open, the keys its earlier
// parts listed.
const snapshotStates = {
  snapshot: 'snapshot',
  listed: 'snapshot:listed',
} as const;

// The JSON a map state of a snapshot keeps; the index checks each value as
// it reads it back.
const snapshotValue: Format<Json> = {
  version: 1,
  encode: (value) => value,
  decode: (version, json) => {
    if (version !== 1)
      throw new TypeError(`A snapshot value of version ${version} is unknown`);
    return json;
  },
};

// The map states that keep a grouped snapshot, one for each of its keyed
// collections, in the checkpoint of the stream, or of the partition, of the
// extract.
const groupedSnapshotStates = {
  groups: 'diff',
  unknown: 'diff:unknown',
  listed: 'diff:listed',
} as const;

// The grouped snapshot that the last STATE of the stream, or of the
// partition, committed in its map states, with the map states it was resumed
// from, which each diff of it writes its changes into. One value holds both,
// so a diff cannot pair an index with map states of another snapshot (#9487).
export class ResumedGroupedSnapshot implements AsyncDisposable {
  // The snapshot in a SQLite index on disk, so the heap of a pass does not
  // grow with the keys of the stream (ADR 0045). It is empty before the
  // first scan, and in a full refresh, which compares nothing. Each diff
  // leaves in it the snapshot of its scan, which the next diff, such as the
  // next part of a scan in parts, compares with.
  readonly index: GroupedSnapshotIndex;
  readonly states: PartitionStates;

  constructor(index: GroupedSnapshotIndex, states: PartitionStates) {
    this.index = index;
    this.states = states;
  }

  // The claim of a pipeline's pass holds the index, and its next pass diffs
  // against it with no read of the store while it equals the stored snapshot
  // (ADR 0049); the disposal leaves that one open.
  async [Symbol.asyncDispose](): Promise<void> {
    await this.index[Symbol.asyncDispose]();
  }
}

// The grouped snapshot of the extract whose map states are states. The
// caller disposes of it.
export async function resumeGroupedSnapshot(
  { syncMode }: CopyConfiguration,
  states: PartitionStates,
): Promise<ResumedGroupedSnapshot> {
  if (syncMode !== 'incremental')
    return new ResumedGroupedSnapshot(new SqliteGroupedSnapshotIndex(), states);
  if (states instanceof ClaimedStates)
    return new ResumedGroupedSnapshot(
      await states.groupedSnapshotIndex((index) => fillGrouped(index, states)),
      states,
    );
  await using stack = new AsyncDisposableStack();
  const index = stack.use(new SqliteGroupedSnapshotIndex());
  await fillGrouped(index, states);
  stack.move();
  return new ResumedGroupedSnapshot(index, states);
}

// Fills index with the grouped snapshot in the map states of states.
async function fillGrouped(
  index: SqliteGroupedSnapshotIndex,
  states: PartitionStates,
): Promise<void> {
  await index.fill({
    groups: states.state(groupedSnapshotStates.groups, snapshotValue).entries(),
    unknown: states
      .state(groupedSnapshotStates.unknown, snapshotValue)
      .entries(),
    listed: states.state(groupedSnapshotStates.listed, snapshotValue).entries(),
  });
}

// diffSnapshot for a scan whose records come from inputs the source can
// fingerprint cheaply: in an incremental copy, a group whose fingerprint
// matches snapshot, and a kept group, which the source knows did not
// change, keep their records without reading them. snapshot is what
// resumeGroupedSnapshot gives, and each STATE commits only the values that
// changed.
export async function* diffGroupedSnapshot<
  Data extends Record<string, unknown>,
>(
  { stream, syncMode }: CopyConfiguration,
  groups:
    | AsyncIterable<SnapshotGroup<Data> | KeptGroup | FailedGroup>
    | Iterable<SnapshotGroup<Data> | KeptGroup | FailedGroup>,
  { index, states }: ResumedGroupedSnapshot,
  options: SnapshotDiffOptions,
): AsyncGenerator<SnapshotMessage<Data>> {
  const deduplication = deduplicationOf(stream);
  const differential = differentialOf<Data>(
    deduplication,
    policyOf(stream, options.policy),
  );
  if (syncMode !== 'incremental') {
    for await (const group of groups) {
      // A failed group gives no records to replace the target with; its
      // failure fails the read, so the target keeps its last complete scan.
      if ('failed' in group) continue;
      // A full refresh replaces its target, so it must read every group.
      if ('kept' in group)
        throw new TypeError(
          `Stream ${stream.name} kept group ${group.key} in a full refresh, which reads every group`,
        );
      for await (const data of group.records())
        yield { stream: stream.name, data };
    }
    return;
  }
  const { continues, state = { from: null, to: null } } = options;
  for await (const change of differential.diffGroups(
    untilStopped(groups, options.signal),
    index,
    continues === undefined ? { stateEvery } : { continues },
  )) {
    if (!('state' in change)) {
      yield messageOf(deduplication, change);
      continue;
    }
    if (states instanceof ClaimedStates) states.advanced();
    writeChanges(states, groupedSnapshotStates.groups, change.state.groups);
    writeChanges(states, groupedSnapshotStates.unknown, change.state.unknown);
    writeListed(states, groupedSnapshotStates.listed, change.state.listed);
    // Only the finish ends the diff, so only it carries the state after it.
    yield {
      type: 'STATE',
      stream: stream.name,
      state: change.type === 'finish' ? state.to : state.from,
    };
  }
}

// Writes what changed in one collection of the snapshot into its map state,
// for the next STATE to commit. Each value is JSON as a STATE's state is.
function writeChanges(
  states: PartitionStates,
  name: string,
  changes: KeyedChanges<unknown>,
): void {
  const state = states.state(name, snapshotValue);
  for (const [key, value] of changes.put) {
    if (!lossless(value))
      throw new TypeError(
        `Checkpoint state ${name} value ${key} must be losslessly JSON serializable`,
      );
    wellFormed(value, `Checkpoint state ${name} value ${key}`);
    state.set(key, value);
  }
  for (const key of changes.remove) state.delete(key);
}

// Writes the listed keys of a scan in parts. The STATE that ends a scan
// removes every listed key, so it clears the map state in place of a delete
// for each key, which would hold every key of the scan until the commit.
function writeListed(
  states: PartitionStates,
  name: string,
  changes: KeyedChanges<true>,
): void {
  const state = states.state(name, snapshotValue);
  const [removed] = changes.remove;
  if (removed !== undefined) state.clear();
  for (const [key, value] of changes.put) state.set(key, value);
}

// Each item of a scan until signal aborts. A scan that finds nothing changed
// may never wait on I/O, and then no other task runs until it ends: not the
// host's stop, its timers nor the requests it serves. So the scan gives the
// event loop a turn every turnItems items, and once the run is cancelled it
// ends with the signal's reason, never as a complete scan the differential
// could delete the unread keys of.
async function* untilStopped<Item>(
  items: AsyncIterable<Item> | Iterable<Item>,
  signal: AbortSignal | undefined,
): AsyncGenerator<Item> {
  let read = 0;
  for await (const item of items) {
    if (++read % turnItems === 0) await setImmediate();
    signal?.throwIfAborted();
    yield item;
  }
}

// The most items a scan reads without letting another task run. A count, not
// a time, so the turns do not depend on a clock: an item diffs in
// microseconds, so a turn comes within a few milliseconds.
const turnItems = 1000;

// A stream that declares no emitsDeletes has an upstream that forgets
// records rather than deleting them: every vanished key leaves the snapshot
// without a DELETE, and its row stays loaded.
class Forgetting extends DeletionPolicy {
  override vanished(): Verdict {
    return 'expired';
  }
}

function deduplicationOf(stream: Stream): Deduplication {
  if (!stream.sourceDefinedCursor)
    throw new TypeError(
      `Stream ${stream.name} must declare sourceDefinedCursor to diff snapshots`,
    );
  return new Deduplication(stream, stream.primaryKey);
}

function differentialOf<Data extends Record<string, unknown>>(
  deduplication: Deduplication,
  policy: DeletionPolicy,
  fingerprint?: (record: Data) => string,
): SnapshotDifferential<Data> {
  const { stream } = deduplication;
  return new SnapshotDifferential<Data>({
    name: stream.name,
    primaryKey: stream.primaryKey,
    key: (record) =>
      deduplication.primaryKey.map((field) =>
        deduplication.value(record, field),
      ),
    expiresBy: stream.expiresBy,
    policy,
    ...(fingerprint === undefined ? {} : { fingerprint }),
  });
}

function policyOf(
  stream: Stream,
  policy: DeletionPolicy | undefined,
): DeletionPolicy {
  if (stream.listsEveryRow) {
    if (policy !== undefined)
      throw new TypeError(
        `Stream ${stream.name} declares listsEveryRow, so its snapshot diff takes no policy`,
      );
    return new ClosedWorld();
  }
  if (!stream.emitsDeletes) {
    if (policy !== undefined)
      throw new TypeError(
        `Stream ${stream.name} emits no deletions, so its snapshot diff takes no policy`,
      );
    return new Forgetting();
  }
  if (policy === undefined)
    throw new TypeError(
      stream.expiresBy === undefined
        ? `Stream ${stream.name} emits deletions with no snapshot diff policy: a stream whose every read lists every row declares listsEveryRow, otherwise its diff takes Retention for an upstream that expires records, or ClosedWorld for reads that do not list every row each sync, such as a scan that continues across runs`
        : `Stream ${stream.name} expires by ${stream.expiresBy}, so its snapshot diff needs a policy, such as Retention(horizon)`,
    );
  return policy;
}

// The record or the DELETE of a change of the scan.
function messageOf<Data>(
  deduplication: Deduplication,
  change: Exclude<
    SnapshotChange<Data, unknown>,
    { readonly type: 'flush' | 'finish' }
  >,
): RowMessage<Data> {
  const { stream } = deduplication;
  if (change.type !== 'delete')
    return { stream: stream.name, data: change.record };
  return {
    type: 'DELETE',
    stream: stream.name,
    // The differential can keep bytes in a key; a stream's key fields are
    // scalars, so the deleted key passes the same check its record did.
    key: Object.fromEntries(
      deduplication.primaryKey.map((field) => [
        field,
        deduplication.value(change.key, field),
      ]),
    ),
  };
}
