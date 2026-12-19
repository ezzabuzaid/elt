import type {
  Engine,
  Format,
  MapState,
  PartitionContext,
  StreamPartition,
  Write,
} from '@zukhruf/checkpoint';
import type { SnapshotIndex } from '@zukhruf/snapshot-differential';

import type { CopyPosition } from './copy-position.ts';
import type { PartitionStates } from './source.ts';

// An index that equals the snapshot that checkpoint checkpointId of its
// partition saved, as the claim of epoch committed it.
type Kept = {
  readonly index: SnapshotIndex;
  readonly epoch: bigint;
  readonly checkpointId: number;
};

// The snapshot index of each partition of one connection's copies that the
// last pass left equal to the checkpoint that it committed, kept from one
// pass of a run or a watch to the next, as Flink's local recovery keeps a
// task's state on its machine and reads the remote copy only when the local
// one is not known to match (ADR 0049). A pass that finds its partition's
// index here diffs against it and reads no snapshot from the store.
export class SnapshotIndexes implements AsyncDisposable {
  readonly #kept = new Map<string, Kept>();

  // The map states of the partition that context claimed, with the index
  // kept of its snapshot when it still equals the stored one: no claim or
  // reset came between the claim that committed it and this one, as each
  // takes the next epoch (checkpoint ADR 0019), and this claim read the
  // checkpoint that the index equals. Any other kept index is disposed.
  async claimed<E extends Engine>(
    context: PartitionContext<CopyPosition, E>,
  ): Promise<ClaimedStates<E>> {
    const key = this.#key(context);
    const kept = this.#kept.get(key);
    if (kept === undefined) return new ClaimedStates(context, this, unfilled);
    this.#kept.delete(key);
    if (
      context.epoch.value === kept.epoch + 1n &&
      context.checkpoint?.checkpointId === kept.checkpointId
    )
      return new ClaimedStates(context, this, {
        kind: 'mirrored',
        index: kept.index,
        checkpointId: kept.checkpointId,
      });
    await kept.index[Symbol.asyncDispose]();
    return new ClaimedStates(context, this, unfilled);
  }

  // Keeps index, which equals the snapshot that checkpoint checkpointId of
  // context's partition saved, for the next pass.
  async keep<E extends Engine>(
    context: PartitionContext<CopyPosition, E>,
    index: SnapshotIndex,
    checkpointId: number,
  ): Promise<void> {
    const key = this.#key(context);
    const replaced = this.#kept.get(key);
    this.#kept.set(key, { index, epoch: context.epoch.value, checkpointId });
    await replaced?.index[Symbol.asyncDispose]();
  }

  #key({ stream, partition }: StreamPartition): string {
    return JSON.stringify([stream, partition]);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    const kept = [...this.#kept.values()];
    this.#kept.clear();
    for (const { index } of kept) await index[Symbol.asyncDispose]();
  }
}

// No diff of the claim asked for the index yet.
type Unfilled = { readonly kind: 'unfilled' };
// The index holds a state of the diff that no commit of the claim saved.
type Ahead = { readonly kind: 'ahead'; readonly index: SnapshotIndex };
// The index equals the snapshot that checkpoint checkpointId saved.
type Mirrored = {
  readonly kind: 'mirrored';
  readonly index: SnapshotIndex;
  readonly checkpointId: number;
};

const unfilled: Unfilled = { kind: 'unfilled' };

// The map states of one incremental claim of a pass, with the snapshot index
// of its partition. Only a snapshot diff changes the map states of a
// snapshot, and it writes each state of its index into them before the
// STATE that commits it, so the index is the committed snapshot with the
// claim's uncommitted changes over it. Each commit of the claim saves those
// changes, and then the index equals the checkpoint it committed. Disposed
// when the pass ends, it gives an index that equals its last checkpoint to
// the connection's SnapshotIndexes, and disposes any other.
export class ClaimedStates<E extends Engine>
  implements PartitionStates, AsyncDisposable
{
  readonly #context: PartitionContext<CopyPosition, E>;
  readonly #indexes: SnapshotIndexes;
  #snapshot: Unfilled | Ahead | Mirrored;

  constructor(
    context: PartitionContext<CopyPosition, E>,
    indexes: SnapshotIndexes,
    snapshot: Unfilled | Mirrored,
  ) {
    this.#context = context;
    this.#indexes = indexes;
    this.#snapshot = snapshot;
  }

  state<V>(name: string, format: Format<V>): MapState<V> {
    return this.#context.state(name, format);
  }

  // The index of the snapshot in the map states: the one kept from the last
  // pass, or the one an earlier diff of this claim used, else the one that
  // fill makes from the map states.
  async snapshotIndex(
    fill: () => Promise<SnapshotIndex>,
  ): Promise<SnapshotIndex> {
    if (this.#snapshot.kind !== 'unfilled') return this.#snapshot.index;
    const index = await fill();
    this.#snapshot = { kind: 'ahead', index };
    return index;
  }

  // The diff made a new state of the index, which the next commit saves.
  advanced(): void {
    if (this.#snapshot.kind === 'unfilled')
      throw new TypeError(
        'A diff advanced a snapshot index it never asked for',
      );
    this.#snapshot = { kind: 'ahead', index: this.#snapshot.index };
  }

  // Commits position with the map states' changes, in write's transaction
  // when it is given (ADR 0038).
  async commit(
    position: CopyPosition,
    write: Write<E> | undefined,
  ): Promise<void> {
    const { checkpointId } = await this.#context.commit(
      position,
      write === undefined ? {} : { write },
    );
    if (this.#snapshot.kind !== 'unfilled')
      this.#snapshot = {
        kind: 'mirrored',
        index: this.#snapshot.index,
        checkpointId,
      };
  }

  async [Symbol.asyncDispose](): Promise<void> {
    const snapshot = this.#snapshot;
    this.#snapshot = unfilled;
    if (snapshot.kind === 'mirrored')
      await this.#indexes.keep(
        this.#context,
        snapshot.index,
        snapshot.checkpointId,
      );
    else if (snapshot.kind === 'ahead')
      await snapshot.index[Symbol.asyncDispose]();
  }
}
